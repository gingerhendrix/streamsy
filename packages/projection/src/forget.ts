import { Effect } from "effect";
import { assertCheckpointKeyVersion, type ProjectionKey } from "./checkpoint-store.ts";
import type { WritePath } from "./write/model.ts";
import { remove } from "./write/path.ts";

/**
 * Deletes a live checkpoint and keeps the records of the streams the binding owns, so
 * retirement can still find them. A routed binding marks them forgotten. Preserves
 * retirement tombstones. Stop the follower first, or use a new generation.
 * Pass the binding from `declaration.at(params)`, or `declaration.singleton`, for a
 * routed projection. A bare key deletes the checkpoint and leaves the route records live.
 * Delete stream outputs first, because forgetting restarts their producer sequences.
 * A `process` with `transaction: true` runs its `cleanup` in the same transaction.
 */
export const forget = <R>(projection: ProjectionKey & { readonly writePath: WritePath<R> }) =>
  Effect.gen(function* () {
    assertCheckpointKeyVersion(projection);
    yield* remove(projection.writePath, projection);

    return yield* Effect.void;
  });
