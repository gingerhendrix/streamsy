/** `View.saved`: the rows type of a circuit and a circuitOutputs binding, and routed outputs. */
import type { ReadFailure, StorageOwner } from "@streamsy/core";
import { Streamsy } from "@streamsy/core";
import { Projection, type ProjectionFault } from "@streamsy/projection";
import { Effect, Schema } from "effect";
import { View } from "../src/index.ts";

const Order = Schema.Struct({ orderId: Schema.String, total: Schema.Finite });

class Orders extends Streamsy.state<Orders>()("SavedTypes/Orders", "orders/:shop", {
  params: { shop: Schema.String },
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

class Totals extends Streamsy.state<Totals>()("SavedTypes/Totals", "totals/:shop/g/:generation", {
  params: { shop: Schema.String, generation: Schema.FiniteFromString },
  collections: {
    order: { schema: Order, key: "orderId" },
    total: {
      schema: Schema.Struct({ shop: Schema.String, revenue: Schema.Finite }),
      key: "shop",
    },
  },
}) {}

class Large extends Streamsy.state<Large>()("SavedTypes/Large", "large/:shop/g/:generation", {
  params: { shop: Schema.String, generation: Schema.FiniteFromString },
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

class Routed extends Streamsy.state<Routed>()(
  "SavedTypes/Routed",
  "routed/:shop/g/:generation/:bucket",
  {
    params: { shop: Schema.String, generation: Schema.FiniteFromString, bucket: Schema.String },
    collections: { order: { schema: Order, key: "orderId" } },
  },
) {}

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

const orders = View.from(Orders, "order");

const totals = orders
  .groupBy(() => ({ shop: View.literal("a") }))
  .aggregate((order) => ({ revenue: View.sum(order.total) }));

// ---------- View.circuit: the rows of each view, without an output level ----------

const single = View.circuit({
  id: "saved-single",
  params: Orders.paramCodecs,
  output: Projection.perGeneration(Totals, "generation"),
  views: { order: orders, total: totals },
});

const singleSaved = View.saved(single.at({ shop: "a" }));

type SingleRows = Effect.Success<typeof singleSaved>["rows"];

export type SingleChecks = [
  Assert<
    Same<
      SingleRows,
      {
        readonly order: ReadonlyArray<View.Row<typeof orders>>;
        readonly total: ReadonlyArray<View.Row<typeof totals>>;
      }
    >
  >,
  Assert<Same<SingleRows["total"][number]["revenue"], number>>,
  Assert<Same<Effect.Error<typeof singleSaved>, ProjectionFault | ReadFailure>>,
  Assert<Same<Effect.Services<typeof singleSaved>, StorageOwner | Totals | Streamsy.Owned<Totals>>>,
];

// ---------- View.circuitOutputs: by output, then by view, without routed outputs ----------

const multiple = View.circuitOutputs({
  id: "saved-multiple",
  params: Orders.paramCodecs,
  outputs: {
    totals: Projection.perGeneration(Totals, "generation"),
    large: Projection.perGeneration(Large, "generation"),
    routed: Projection.perGeneration(Routed, "generation", { routeBy: ["bucket"] }),
  },
  views: {
    totals: { order: orders, total: totals },
    large: { order: orders.where((order) => order.total.gt(100)) },
    routed: { order: View.routed(orders, { by: (order) => ({ bucket: order.orderId }) }) },
  },
});

const multipleSaved = View.saved(multiple.at({ shop: "a" }));

type MultipleRows = Effect.Success<typeof multipleSaved>["rows"];

export type MultipleChecks = [
  Assert<Same<keyof MultipleRows, "totals" | "large">>,
  Assert<Same<MultipleRows["totals"], SingleRows>>,
  Assert<Same<MultipleRows["large"], { readonly order: ReadonlyArray<View.Row<typeof orders>> }>>,
];

// One output named `output` keeps its output level in a circuitOutputs binding.
const named = View.circuitOutputs({
  id: "saved-named",
  params: Orders.paramCodecs,
  outputs: { output: Projection.perGeneration(Large, "generation") },
  views: { output: { order: orders } },
});

const namedSaved = View.saved(named.at({ shop: "a" }));

export type NamedChecks = [
  Assert<
    Same<
      Effect.Success<typeof namedSaved>["rows"],
      { readonly output: { readonly order: ReadonlyArray<View.Row<typeof orders>> } }
    >
  >,
];

// ---------- a View.circuit with a routed output does not type-check ----------

const routed = View.circuit({
  id: "saved-routed",
  params: Orders.paramCodecs,
  output: Projection.perGeneration(Routed, "generation", { routeBy: ["bucket"] }),
  views: { order: View.routed(orders, { by: (order) => ({ bucket: order.orderId }) }) },
});

/* oxlint-disable effecttsgo/any-unknown-in-error-context -- A rejected argument leaves the services unresolved. */
// @ts-expect-error View.saved does not read a routed output
void View.saved(routed.at({ shop: "a" }));

// @ts-expect-error View.saved takes a binding, not a declaration
void View.saved(single);

// @ts-expect-error View.saved takes a circuit binding
void View.saved({ id: "not-a-circuit", generation: 1, params: {} });
/* oxlint-enable effecttsgo/any-unknown-in-error-context */
