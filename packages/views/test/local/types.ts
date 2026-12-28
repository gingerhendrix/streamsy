import { Streamsy } from "@streamsy/core";
import { Effect, Schema, type Scope } from "effect";
import {
  View,
  type LocalCircuit,
  type LocalDefinition,
  type LocalHost,
  type LocalInputChange,
  type LocalOutputChange,
  type LocalParameterExpressions,
  type LocalParamValues,
  type LocalSeedRow,
  type ViewClosed,
  type ViewDataFault,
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

type Fault = ViewClosed | ViewDataFault;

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
  // @ts-expect-error the parameter takes the schema Type, a number
  void declaration.open(host, { shop: "typed", minimum: "2" }, { seed: [] });

  // @ts-expect-error only declared views appear in rows
  const missingView = circuit.rows().missing;

  // @ts-expect-error no caller-side staging
  const stage = circuit.stage;

  void declaration.open(
    host,
    { shop: "typed", minimum: 2 },
    {
      // @ts-expect-error a seed contains current rows
      seed: [{ state: Shop.key, collection: "order", key: "o", kind: "delete" }],
    },
  );

  const transaction: Effect.Effect<never, "failure"> = host.transaction(
    Effect.fail("failure" as const),
  );

  return { transaction, missingView, stage };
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

export function checkChanges(host: LocalHost) {
  const order = View.upsert(Shop, "order", { orderId: "o", customerId: "c", total: 1 });
  const item = View.upsert(Catalog, "item", { id: "i" });
  const gone = View.remove(Shop, "order", "o");

  // A seed can mix rows of two State classes.
  const seed = [order, item];
  void declaration.open(host, { shop: "typed", minimum: 2 }, { seed });

  // @ts-expect-error a seed contains current rows
  void declaration.open(host, { shop: "typed", minimum: 2 }, { seed: [gone] });

  // @ts-expect-error unknown collection
  void View.upsert(Shop, "orders", { orderId: "o", customerId: "c", total: 1 });

  // @ts-expect-error wrong field type
  void View.upsert(Shop, "order", { orderId: "o", customerId: "c", total: "1" });

  // @ts-expect-error unknown collection
  void View.remove(Catalog, "items", "i");

  return [seed satisfies readonly LocalSeedRow[], gone satisfies LocalInputChange] as const;
}

export type LocalChangeChecks = [
  Assert<Same<LocalSeedRow, Extract<LocalInputChange, { readonly kind: "upsert" }>>>,
  Assert<Same<ReturnType<typeof View.remove>, LocalInputChange>>,
];

// Local params accept any schema record, including schemas whose encoded form is not a string.
const schemaParams = {
  shop: Schema.String,
  minimum: Schema.Finite,
  window: Schema.Struct({ from: Schema.Finite, to: Schema.Finite }),
};

const schemaDeclaration = View.local({
  id: "local-types-schema-params",
  params: schemaParams,
  views: ({ minimum }) => ({ orders: orders.where((row) => row.total.gt(minimum)) }),
});

export function checkSchemaParams(host: LocalHost) {
  void schemaDeclaration.open(
    host,
    { shop: "s", minimum: 1, window: { from: 0, to: 1 } },
    { seed: [] },
  );

  const window = { from: 0, to: 1 };
  // @ts-expect-error the parameter takes the schema Type
  void schemaDeclaration.open(host, { shop: "s", minimum: "1", window }, { seed: [] });
}

export type LocalParamChecks = [
  Assert<
    Same<
      LocalParamValues<typeof schemaParams>,
      {
        readonly shop: string;
        readonly minimum: number;
        readonly window: { readonly from: number; readonly to: number };
      }
    >
  >,
  Assert<Same<keyof LocalParameterExpressions<typeof schemaParams>, "shop" | "minimum" | "window">>,
];
