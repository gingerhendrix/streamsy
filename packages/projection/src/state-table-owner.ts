import { StorageOwner } from "@streamsy/core";
import { OwnerBackend, OwnerSlot, ownerParts } from "@streamsy/core/internal";
import { Effect } from "effect";
import { memoryStore } from "./state-table-memory.ts";
import { sqlStore } from "./state-table-sql.ts";
import type { Store } from "./state-table-store.ts";

/**
 * The one row store of each owner, so that every StateTable and FoldByKey over the owner
 * shares its rows. A SQL owner keeps them on its client, a memory owner in the heap.
 */
const storeSlot = new OwnerSlot<Store>(({ backend }) =>
  OwnerBackend.$match(backend, {
    Sql: ({ client }) => sqlStore(client),
    Memory: ({ enlist }) => memoryStore(enlist),
  }),
);

/** The row store of `owner`. */
export const ownerStore = (owner: typeof StorageOwner.Service): Store =>
  ownerParts(owner).slot(storeSlot);

/** The row store of the storage owner in context. */
export const currentStore = Effect.map(StorageOwner, ownerStore);
