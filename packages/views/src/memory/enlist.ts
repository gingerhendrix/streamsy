import type { StorageOwner } from "@streamsy/core";
import { memoryEnlist as enlistOn, ownerParts, type MemoryBackend } from "@streamsy/core/internal";

/**
 * Join the memory owner's transaction open on this fiber. A SQL owner has no memory
 * transaction, so its enlist fails as an enlist outside the owner fiber does.
 */
export const memoryEnlist = (owner: typeof StorageOwner.Service): MemoryBackend["enlist"] =>
  enlistOn(ownerParts(owner).backend);
