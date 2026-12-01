import { Streamsy } from "@streamsy/core";
import { Effect, Schema, type Scope } from "effect";
import {
  View,
  type LocalCircuit,
  type LocalDefinition,
  type LocalHost,
  type LocalInputChange,
  type LocalOutputChange,
  type ViewDataFault,
  type ViewFault,
} from "../../src/index.ts";
import { customerTotals, orders, Shop, type Order } from "../circuit/support/shop.ts";

const params = { ...Shop.paramCodecs, minimum: Schema.FiniteFromString };

const declaration = View.local({
  id: "local-types",
  params,
  views: ({ minimum }) => ({
    orders: orders.where((row) => row.total.gt(minimum)),
    totals: customerTotals,
  }),
});

const open = (host: LocalHost) =>
  declaration.open(host, { shop: "typed", minimum: 2 }, { seed: [] });

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

type Views = { orders: typeof orders; totals: typeof customerTotals };

type Circuit = LocalCircuit<Views>;

type Fault = ViewFault | ViewDataFault;

export type LocalTypeChecks = [
  Assert<Same<typeof View.localHost, Effect.Effect<LocalHost, never, Scope.Scope>>>,
  Assert<Same<typeof declaration, LocalDefinition<typeof params, Views>>>,
  Assert<Same<ReturnType<typeof open>, Effect.Effect<Circuit, Fault>>>,
  Assert<Same<Circuit["seeded"], readonly LocalOutputChange[]>>,
  Assert<
    Same<
      Circuit["apply"],
      (changes: readonly LocalInputChange[]) => Effect.Effect<readonly LocalOutputChange[], Fault>
    >
  >,
  Assert<Same<Circuit["close"], Effect.Effect<void, Fault>>>,
  Assert<Same<ReturnType<Circuit["rows"]>["orders"], ReadonlyArray<typeof Order.Type>>>,
  Assert<
    Same<
      ReturnType<Circuit["rows"]>["totals"],
      readonly { customerId: string; orders: number; revenue: number; largest: number }[]
    >
  >,
];

export function check(host: LocalHost, circuit: Circuit) {
  // @ts-expect-error decoded numeric parameter required
  void declaration.open(host, { shop: "typed", minimum: "2" }, { seed: [] });

  // @ts-expect-error only declared views appear in rows
  void circuit.rows().missing;

  // @ts-expect-error no caller-side staging
  void circuit.stage;

  void declaration.open(
    host,
    { shop: "typed", minimum: 2 },
    {
      // @ts-expect-error a seed contains current rows
      seed: [{ state: Shop.key, collection: "order", key: "o", kind: "delete" }],
    },
  );

  const transaction = host.transaction(Effect.fail("failure" as const));

  return transaction satisfies Effect.Effect<never, "failure">;
}

const missingParams = { id: "missing-params", views: { orders } };

// @ts-expect-error the source's shop parameter must be present
View.local(missingParams);

const invalidParams = {
  id: "invalid-params",
  params: { shop: Schema.FiniteFromString },
  views: { orders },
};

// @ts-expect-error the source's shop parameter is a string
View.local(invalidParams);

class Catalog extends Streamsy.state<Catalog>()("ViewsTest/LocalTypesCatalog", "local-types", {
  collections: { item: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

export function checkSingleton(host: LocalHost) {
  const singleton = View.local({
    id: "local-types-singleton",
    views: { items: View.from(Catalog, "item") },
  });

  void singleton.open(host, { seed: [] });
  // @ts-expect-error a definition without params takes no params argument
  void singleton.open(host, {}, { seed: [] });
  // @ts-expect-error a definition with params requires them
  void declaration.open(host, { seed: [] });
}
