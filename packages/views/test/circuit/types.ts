import { Projection } from "@streamsy/projection";
import { type StorageOwner, Streamsy } from "@streamsy/core";
import { Effect, Schema } from "effect";
import { View } from "../../src/index.ts";
import { orders, Shop, Results, circuit, views } from "./support/shop.ts";

const declaration = circuit();

const binding = declaration.at({ shop: "a" });

const run = Projection.run(binding);

// A circuit binding is a bound projection, and a helper over `Projection.Bound` keeps its types.
export const asBound: Projection.Bound = binding;

const runBound = <B extends Projection.Bound>(bound: B) => Projection.run(bound);

const viaHelper = runBound(binding);

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

export type CircuitBackendChecks = [
  Assert<Same<Effect.Services<ReturnType<typeof binding.process>>, StorageOwner | Results>>,
  Assert<
    Same<Effect.Services<typeof run>, StorageOwner | Shop | Results | Streamsy.Owned<Results>>
  >,
  Assert<Same<typeof viaHelper, typeof run>>,
];

Projection.attach(declaration, { durable: true });

void Projection.forget(declaration.at({ shop: "a" }));

void Projection.retire(declaration, { shop: "a" }, { generation: 1 });

// @ts-expect-error a binding requires the declared params
void declaration.at({});

// @ts-expect-error unknown input collection
void View.from(Shop, "missing");

const config = {
  id: "bad",
  params: Shop.paramCodecs,
  output: Projection.perGeneration(Results, "generation"),
};

View.circuit({ ...config, views });

// @ts-expect-error version is no longer a circuit option
View.circuit({ ...config, views, version: 3 });

View.circuitOutputs({
  id: config.id,
  params: config.params,
  outputs: { result: config.output },
  views: { result: views },
  // @ts-expect-error version is no longer a circuit option
  version: 3,
});

const wrongRow = { ...config, views: { goldOrder: orders } };

// @ts-expect-error the output row lacks the customerName field
View.circuit(wrongRow);

const wrongCollection = { ...config, views: { missing: orders } };

// @ts-expect-error unknown output collection
View.circuit(wrongCollection);

const missingKey = orders.select((row) => ({ customerId: row.customerId, total: row.total }));

const wrongKey = { ...config, views: { topOrder: missingKey } };

// @ts-expect-error the output key is required by its row schema
View.circuit(wrongKey);

const conflictingGeneration = { ...config, params: Results.paramCodecs, views };

// @ts-expect-error the generation-bound output parameter is not a circuit parameter
View.circuit(conflictingGeneration);

const missingShop = { ...config, params: {}, views: { topOrder: orders } };

// @ts-expect-error State inputs and output require a matching shop parameter
View.circuit(missingShop);

View.circuit({
  id: "bad",
  params: { shop: Schema.NumberFromString },
  // A param that a view also reads is reported only at the view.
  output: Projection.perGeneration(Results, "generation"),
  // @ts-expect-error view reads a State param that params lacks or types differently
  views: { topOrder: orders },
});

const retry = View.circuit({
  id: "with-retry",
  params: { shop: Schema.String },
  output: Projection.perGeneration(Results, "generation"),
  views,
  bindingRetry: { maxAttempts: 3, onExhausted: () => Effect.fail("reported") },
});

Projection.attach(retry, { durable: true });

// @ts-expect-error a circuit run needs its stream and checkpoint services
// oxlint-disable-next-line effecttsgo/missing-effect-context -- This negative type test deliberately omits the services.
void Effect.runPromise(Projection.run(declaration.at({ shop: "a" })));

const routedOutput = Projection.perGeneration(Results, "generation", { routeBy: ["shop"] });

const routedOrders = View.routed(orders, { by: () => ({ shop: View.literal("all") }) });

const inputsRequireShop = {
  id: "routed-with-input-param",
  params: { shop: Schema.String },
  output: routedOutput,
  views: { topOrder: routedOrders },
};

// @ts-expect-error A parameter is either routed or bound.
View.circuit(inputsRequireShop);

const unboundOrders = View.from(
  // A parameterless State class makes the routed output's param checks independent of input params.
  class AllOrders extends Streamsy.state<AllOrders>()("ViewTypes/AllOrders", "all-orders", {
    collections: Shop.collections,
  }) {},
  "order",
);

const routed = { id: "routed", params: {}, output: routedOutput };

View.circuit({
  ...routed,
  views: { topOrder: View.routed(unboundOrders, { by: () => ({ shop: View.literal("all") }) }) },
});

View.circuit({
  ...routed,
  // @ts-expect-error Every collection of a routed output needs explicit route expressions.
  views: { topOrder: unboundOrders },
});

View.circuit({
  ...routed,
  // @ts-expect-error Route expressions must match the decoded route types.
  views: { topOrder: View.routed(unboundOrders, { by: () => ({ shop: View.literal(1) }) }) },
});

View.circuit({
  ...routed,
  views: {
    // @ts-expect-error Route expressions must supply exactly the routed parameter names.
    topOrder: View.routed(unboundOrders, {
      by: () => ({ shop: View.literal("all"), extra: View.literal(1) }),
    }),
  },
});

// Each mistake in the views is reported at the view's own field, with a message type.

View.circuit({
  ...config,
  views: {
    ...views,
    // @ts-expect-error view row does not fit the output collection: missing customerName
    goldOrder: orders,
  },
});

View.circuit({
  ...config,
  views: {
    ...views,
    // @ts-expect-error output State has no collection with this name
    missing: orders,
  },
});

View.circuit({
  ...config,
  views: {
    ...views,
    // @ts-expect-error View.routed requires a routed output
    topOrder: View.routed(orders, { by: () => ({ shop: View.literal("all") }) }),
  },
});

View.circuit({
  ...routed,
  views: {
    // @ts-expect-error view reads a State param that params lacks or types differently
    topOrder: View.routed(orders, { by: () => ({ shop: View.literal("all") }) }),
  },
});

View.circuitOutputs({
  id: config.id,
  params: config.params,
  outputs: { result: config.output },
  views: {
    result: {
      ...views,
      // @ts-expect-error view row does not fit the output collection: missing customerName
      goldOrder: orders,
    },
  },
});

// @ts-expect-error View.circuit has no outputs; use View.circuitOutputs
View.circuit({ id: config.id, params: config.params, outputs: { result: config.output }, views });

View.circuit({
  ...config,
  views: {
    ...views,
    // @ts-expect-error view row does not fit the output collection: wrongType total
    goldOrder: orders.select((row) => ({
      orderId: row.orderId,
      customerName: row.customerId,
      total: row.orderId,
    })),
  },
});

View.circuit({
  id: "output-param",
  params: {},
  // @ts-expect-error output State reads a param that params lacks or types differently: shop
  output: Projection.perGeneration(Results, "generation"),
  views: { topOrder: unboundOrders },
});

View.circuit({
  ...config,
  // @ts-expect-error views needs a view for each output collection
  views: {},
});

View.circuit({
  ...config,
  // @ts-expect-error an unwrapped output is reported at output only
  output: Results,
  views,
});
