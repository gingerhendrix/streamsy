import { type Effect, type Option } from "effect";
import type { StorageFault } from "../fault.ts";

/**
 * Encoded records on the storage owner, for the projection checkpoint store.
 * Calls inside `StorageOwner.withTransaction` join that transaction.
 */
export interface OwnerRecordsApi {
  readonly read: (key: string) => Effect.Effect<Option.Option<string>, StorageFault>;
  /**
   * A snapshot of the owner's encoded entries whose keys start with this exact prefix.
   * A store that cannot list fails with operation `OWNER_RECORDS_LIST_UNSUPPORTED`.
   * A store whose listing locks rows in a transaction, such as SQL storage on MySQL,
   * reads without locks when `lock` is `false`.
   */
  readonly list: (
    prefix: string,
    options?: { readonly lock?: boolean },
  ) => Effect.Effect<ReadonlyArray<readonly [key: string, encoded: string]>, StorageFault>;
  readonly write: (key: string, encoded: string) => Effect.Effect<void, StorageFault>;
  readonly remove: (key: string) => Effect.Effect<void, StorageFault>;
}

/** The `StorageFault.operation` of an owner store that cannot list its records. */
export const OWNER_RECORDS_LIST_UNSUPPORTED = "records.list.unsupported";
