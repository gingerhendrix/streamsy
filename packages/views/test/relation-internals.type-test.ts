/** Relation internals stay behind a symbol: `View.inputs`, `View.Row` and `View.Any` read them. */
import { Streamsy } from "@streamsy/core";
import { Array, Schema } from "effect";
import { View } from "../src/index.ts";

const Order = Schema.Struct({
  orderId: Schema.String,
  total: Schema.Finite,
  note: Schema.optionalKey(Schema.String),
});

class Orders extends Streamsy.state<Orders>()("RelationInternals/Orders", "orders", {
  collections: { order: { schema: Order, key: "orderId" } },
}) {}

const orders = View.from(Orders, "order");

const large = orders
  .where((row) => row.total.gt(100))
  .select((row) => ({ orderId: row.orderId, total: row.total }));

// ---------- the internals are not properties ----------

// @ts-expect-error the input map is internal, read it with View.inputs
export const hiddenInputs = orders.inputs;

// @ts-expect-error the plan expression is internal
export const hiddenExpression = orders.expression;

// @ts-expect-error the row type is internal, name it with View.Row
export const hiddenRowType = orders.rowType;

// ---------- View.inputs ----------

// The map keeps the exact State declarations the relation reads.
export const inputStates = Array.map(
  [...View.inputs(large).values()],
  ({ state, collection }) => [state.collections.order.key, collection] as const,
);

// ---------- View.Row ----------

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

export const orderRow: Same<View.Row<typeof orders>, typeof Order.Type> = true;

export const largeRow: Same<
  View.Row<typeof large>,
  { readonly orderId: string; readonly total: number }
> = true;

// A hand-written output schema can check itself against the view's row.
export const LargeOrder = Schema.Struct({
  orderId: Schema.String,
  total: Schema.Finite,
}) satisfies Schema.Schema<View.Row<typeof large>>;

export const WrongLargeOrder = Schema.Struct({
  orderId: Schema.String,
  total: Schema.String,
  // @ts-expect-error a field of the wrong type does not satisfy the view's row
}) satisfies Schema.Schema<View.Row<typeof large>>;

// @ts-expect-error a schema that lacks a field of the view's row does not satisfy it
export const PartialLargeOrder = Schema.Struct({ orderId: Schema.String }) satisfies Schema.Schema<
  View.Row<typeof large>
>;

// ---------- View.Any ----------

export const any: readonly View.Any[] = [
  orders,
  large,
  View.routed(orders, { by: (row) => ({ orderId: row.orderId }) }),
];

// @ts-expect-error a plain object is not a relation
export const notAny: View.Any = { inputs: new Map(), expression: {} };
