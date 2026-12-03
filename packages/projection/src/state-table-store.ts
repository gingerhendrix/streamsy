import type { Effect, Option } from "effect";
import type { SqlError } from "effect/sql";
import type { ProjectionFault } from "./fault.ts";
import type { InputOffset } from "./stored-offset.ts";

/**
 * The head of one stream's rows: the offset they reflect, and snapshot state. Stored as text.
 * A table that has applied nothing is at `"-1"`. One written by 0.17 can hold the zero offset.
 */
export interface Head {
  readonly applied_offset: InputOffset;
  readonly epoch: number;
  readonly snapshot_open: number;
}

/** One stored row. `value` is canonical JSON on every backend. */
export interface StoredRow {
  readonly collection: string;
  readonly key: string;
  readonly value: string;
}

/** Only SQL stores fail with `SqlError`. */
export type Query<A> = Effect.Effect<A, SqlError.SqlError>;

export interface ListOptions {
  readonly after?: string | undefined;
  readonly limit?: number | undefined;
}

/**
 * The statements that StateTable and FoldByKey run. `state-table.ts` owns apply, the
 * snapshot epoch rule and every fault, and runs once over either store.
 */
export interface Store {
  /** Fail with `unsupported-composition` outside the storage owner's transaction. */
  readonly writer: (id: string) => Effect.Effect<void, ProjectionFault>;
  /** A unit reads the head with `locked`, so server dialects lock its row until the unit ends. */
  readonly head: (id: string, locked: boolean) => Query<Option.Option<Head>>;
  readonly saveHead: (id: string, head: Head) => Query<void>;
  readonly deleteHead: (id: string) => Query<void>;
  readonly clearRows: (id: string) => Query<void>;
  /** Delete the rows written before snapshot epoch `epoch`. */
  readonly deleteBefore: (id: string, epoch: number) => Query<void>;
  readonly upsertRow: (id: string, row: StoredRow, epoch: number) => Query<void>;
  readonly deleteRow: (id: string, collection: string, key: string) => Query<void>;
  readonly value: (id: string, collection: string, key: string) => Query<Option.Option<string>>;
  /** The stored JSON of each key of `keys` that has a row. */
  readonly values: (
    id: string,
    collection: string,
    keys: ReadonlyArray<string>,
  ) => Query<ReadonlyMap<string, string>>;
  /** Rows in byte order of their keys, after `options.after`, at most `options.limit`. */
  readonly list: (
    id: string,
    collection: string,
    options: ListOptions,
  ) => Query<ReadonlyArray<{ readonly row_key: string; readonly value: string }>>;
  /** Why the store cannot hold a row of `collection` under `key`, if it cannot. */
  readonly unstorable: (collection: string, key: string) => Option.Option<string>;
}
