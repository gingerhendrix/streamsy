import { Context, type Effect } from "effect";
import type { StorageFault, StreamsFault } from "../fault.ts";
import type { StreamId } from "../schema/index.ts";
import type {
  AppendOptions,
  CreateOptions,
  ReadOptions,
  ReadNextOptions,
  ReplaceOptions,
  TrimOptions,
} from "./options.ts";
import type {
  HeadError,
  ReadError,
  ReadNextError,
  CreateError,
  AppendError,
  RemoveError,
  TrimError,
} from "./errors.ts";
import type {
  AppendResult,
  CreateResult,
  HeadResult,
  ReadResult,
  ReadNextResult,
  TrimResult,
} from "./results.ts";

export interface Reader<E = StorageFault> {
  readonly head: (id: StreamId) => Effect.Effect<HeadResult, HeadError | E>;
  readonly read: (id: StreamId, options?: ReadOptions) => Effect.Effect<ReadResult, ReadError | E>;
  readonly readNext: (
    id: StreamId,
    options: ReadNextOptions,
  ) => Effect.Effect<ReadNextResult, ReadNextError | E>;
}

export interface Writer<E = StorageFault> {
  readonly create: (
    id: StreamId,
    options?: CreateOptions,
  ) => Effect.Effect<CreateResult, CreateError | E>;
  readonly fork: (
    id: StreamId,
    source: StreamId,
    options?: Omit<CreateOptions, "forkedFrom">,
  ) => Effect.Effect<CreateResult, CreateError | E>;
  readonly append: (
    id: StreamId,
    options: AppendOptions,
  ) => Effect.Effect<AppendResult, AppendError | E>;
  readonly remove: (id: StreamId) => Effect.Effect<void, RemoveError | E>;
  /**
   * Replace the messages of a State stream at or below `through` with a snapshot of its rows at
   * that offset. Every message there must be a State message. Only the storage owner can do
   * this: a remote writer fails with `NotSupported`, feature `compact`.
   */
  readonly compact: (
    id: StreamId,
    options: TrimOptions,
  ) => Effect.Effect<TrimResult, TrimError | E>;
  /**
   * Remove the messages at or below `through`. A later read from a cursor below `through` fails
   * with `OffsetGone`. It takes any stream, State streams included, where it can lose rows: use
   * `compact` to keep them. A remote writer fails with `NotSupported`, feature `trim`.
   */
  readonly trim: (id: StreamId, options: TrimOptions) => Effect.Effect<TrimResult, TrimError | E>;
  /**
   * Replace the messages at or below `through` with the messages that `options.replace` returns.
   * A later read from a cursor below the first of them fails with `OffsetGone`. A remote writer
   * fails with `NotSupported`, feature `compact`.
   */
  readonly replace: <E2, R>(
    id: StreamId,
    options: ReplaceOptions<E, E2, R>,
  ) => Effect.Effect<TrimResult, TrimError | E | E2, R>;
}

export class StreamsReader extends Context.Service<StreamsReader, Reader<StreamsFault>>()(
  "@streamsy/core/StreamsReader",
) {}

export class StreamsWriter extends Context.Service<StreamsWriter, Writer<StreamsFault>>()(
  "@streamsy/core/StreamsWriter",
) {}
