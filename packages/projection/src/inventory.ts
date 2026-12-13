import { Array, Effect, Order } from "effect";
import { CheckpointStore, unsupportedBindingList, type StoredBinding } from "./checkpoint-store.ts";
import type { ProjectionFault } from "./fault.ts";
import { canonicalParams } from "./unit.ts";

/** One binding that `inventory` found. */
export interface InventoryBinding {
  readonly generation: number;
  /** The encoded params, as stored. No codec is needed to read them. */
  readonly params: Record<string, string>;
  /**
   * `live` for a checkpoint, `retired` for a retirement tombstone, and `absent` when only
   * stream records remain, as after a `forget`.
   */
  readonly record: StoredBinding["record"];
  /** The streams that the binding's records say it owns. */
  readonly streams: number;
}

export const bindingOrder = Order.make<Pick<StoredBinding, "generation" | "params">>(
  (left, right) =>
    Order.Number(left.generation, right.generation) ||
    Order.String(canonicalParams(left.params), canonicalParams(right.params)),
);

/** Every binding of an id in the store, with its records, sorted by generation and params. */
export const storedBindings = Effect.fn("Projection.storedBindings")(function* (id: string) {
  const store = yield* CheckpointStore;

  if (store.inventory === undefined) return yield* unsupportedBindingList();

  return Array.sort(yield* store.inventory(id), bindingOrder);
});

/**
 * Lists every binding of a projection id that the store holds records for, in every
 * generation: its checkpoint or retirement tombstone, and the streams it owns. It needs
 * no declaration, so it also finds a projection that has left the code. Sorted by
 * generation and then params.
 *
 * A binding that never committed a unit owns nothing and is not listed.
 */
export const inventory = Effect.fn("Projection.inventory")(function* (projection: {
  readonly id: string;
}): Effect.fn.Return<ReadonlyArray<InventoryBinding>, ProjectionFault, CheckpointStore> {
  return Array.map(
    yield* storedBindings(projection.id),
    ({ generation, params, record, streams }): InventoryBinding => ({
      generation,
      params,
      record,
      streams: streams.length,
    }),
  );
});
