import { RawCollections, rejectAccepted, validateFrontier } from "./frontier.ts";
import type { FrontierStream } from "./frontier-projection.ts";
import type { FrontierServices, OneWithin } from "./declaration.ts";
import { Array, Effect, Option, Predicate, Record, Schema } from "effect";
import type { SqlError } from "effect/sql";
import {
  DurableState,
  EncodeFault,
  type Frontier,
  type InputOffset,
  Offset,
  StorageFault,
  StorageOwner,
  StreamAddress,
  type StreamId,
  type StreamNotFound,
  type StreamsFault,
  type Streamsy,
  isStreamsFault,
} from "@streamsy/core";
import { Streams, StreamsWriter, type StreamRoute } from "@streamsy/core/protocol";
import type { Slice, Slices } from "./batch.ts";
import type { WritePath } from "./write/model.ts";
import { writePath } from "./write/path.ts";
import {
  declare,
  outputService,
  rejectProjectionVersion,
  type DeclarationBindings,
  type DeclarationCore,
} from "./declaration.ts";
import {
  ProjectionFault,
  HistoryUnavailable,
  InvalidRecord,
  InvalidSource,
  OutputRejected,
  inputNotFound,
  isInputLoss,
  outputReason,
  type ProjectionFaultReason,
} from "./fault.ts";
import { inOwnerTransaction, storageFault } from "./storage-fault.ts";
import { START, knownOffset, storedOffset } from "./stored-offset.ts";
import { Change, message } from "./state-table-message.ts";
import { decodeRow, encodeRow, storedValues } from "./state-table-rows.ts";
import { currentStore, ownerStore } from "./state-table-owner.ts";
import {
  bindDeclaration,
  OwnerBackend,
  ownerParts,
  type Bindable,
  ZERO_OFFSET,
} from "@streamsy/core/internal";
import { createTables } from "./state-table-sql.ts";
import type { Head, Store } from "./state-table-store.ts";
import { TransactionGenerationOutputs } from "./per-generation.ts";

const empty: Head = { applied_offset: START, epoch: 0, snapshot_open: 0 };

/** The offset that the rows reflect. A table with no head has no rows. */
const appliedOffset = (store: Store, id: string) =>
  Effect.map(
    store.head(id, false),
    (stored) => Option.getOrElse(stored, () => empty).applied_offset,
  );

const sqlFault = (id: string) => (cause: SqlError.SqlError) =>
  new ProjectionFault({
    phase: "handler",
    reason: storageFault(`stateTable.update ${id}`)(cause),
  });

/** A storage or transport fault of a read is the reason of the fault. */
const readFault = (cause: StreamsFault) => new ProjectionFault({ phase: "read", reason: cause });

/** Writes outside the storage owner's transaction would outlive a rolled-back unit. */
const writer = (id: string) =>
  Effect.gen(function* () {
    const store = yield* currentStore;
    yield* store.writer(id);

    return store;
  });

const apply = Effect.fn("StateTable.apply")(
  function* (
    store: Store,
    id: string,
    before: Pick<Head, "epoch" | "snapshot_open">,
    items: ReadonlyArray<string>,
  ) {
    let epoch = before.epoch;
    let open = before.snapshot_open;
    let reset = false;

    for (const item of items) {
      yield* Change.$match(yield* message(item), {
        Control: ({ control }) => {
          if (control === "reset") {
            open = 0;
            reset = true;

            return store.clearRows(id);
          }

          if (control === "snapshot-start") {
            epoch += 1;
            open = 1;

            return Effect.void;
          }

          if (open === 0) return Effect.void;
          open = 0;

          return store.deleteBefore(id, epoch);
        },
        Upsert: (row) =>
          Option.match(store.unstorable(row.collection, row.key), {
            onNone: () => store.upsertRow(id, row, epoch),
            onSome: (reason) =>
              Effect.fail(
                new ProjectionFault({
                  phase: "handler",
                  reason: new InvalidRecord({
                    message: `A stored message of ${id} has a row that the table cannot store. ${reason}`,
                  }),
                }),
              ),
          }),
        // The table holds no row under a key that it cannot store.
        Delete: ({ collection, key }) =>
          Option.isSome(store.unstorable(collection, key))
            ? Effect.void
            : store.deleteRow(id, collection, key),
      });
    }

    return { head: { epoch, snapshot_open: open }, reset };
  },
  (effect, _store, id) =>
    Effect.catchTag(
      effect,
      "SchemaError",
      (cause) =>
        new ProjectionFault({
          phase: "handler",
          reason: new InvalidRecord({
            message: `A stored message of ${id} is not a State message`,
            cause,
          }),
        }),
    ),
);

/**
 * Create the row index on a SQL storage owner (SQLite, Postgres or MySQL) at host
 * startup, outside storage migrations. A memory owner needs none, so it does nothing.
 */
export const migrate: Effect.Effect<void, ProjectionFault | SqlError.SqlError, StorageOwner> =
  Effect.gen(function* () {
    const { backend } = ownerParts(yield* StorageOwner);

    if (OwnerBackend.$is("Sql")(backend)) yield* createTables(backend.client);
  }).pipe(Effect.withSpan("StateTable.migrate"));

/** The State stream as stored JSON text, so that apply never needs a collection schema. */
type Raw<R> = Streamsy.Address<string, R>;

const synchronize = <R>(address: Raw<R>): Effect.Effect<void, ProjectionFault, StorageOwner | R> =>
  Effect.gen(function* () {
    const store = yield* writer(address.id);
    const { wire } = yield* address.stream;

    const unavailable = () =>
      new ProjectionFault({
        phase: "read",
        reason: new HistoryUnavailable({
          message: `Required history of ${address.id} is unavailable`,
        }),
      });

    const notFound = (cause: StreamNotFound) =>
      new ProjectionFault({ phase: "read", reason: inputNotFound(address.id, cause) });

    const stored = yield* store.head(address.id, true);

    const tail = yield* wire.head(address.id).pipe(
      Effect.catchTags({
        StreamNotFound: notFound,
        StreamGone: unavailable,
        StorageFault: readFault,
        TransportFault: readFault,
      }),
    );

    let state = Option.getOrElse(stored, () => empty);

    if (
      Option.isNone(stored) ||
      (state.applied_offset !== START && Offset.compare(state.applied_offset, tail.offset) > 0)
    ) {
      yield* store.clearRows(address.id);
      state = empty;
    }

    while (
      state.applied_offset === START ||
      Offset.compare(state.applied_offset, tail.offset) < 0
    ) {
      const start = yield* storedOffset(state.applied_offset, {
        phase: "read",
        what: `The applied offset of ${address.id}`,
      });

      const read = yield* wire.read(address.id, { offset: start, touch: false }).pipe(
        Effect.asSome,
        // A read from "-1" never fails with `OffsetGone`. If one does, give up.
        Effect.catchTag("OffsetGone", () =>
          state.applied_offset === START ? Effect.fail(unavailable()) : Effect.succeedNone,
        ),
        Effect.catchTags({
          InvalidReadRequest: (cause) =>
            new ProjectionFault({
              phase: "read",
              reason: new InvalidSource({ message: cause.message, cause }),
            }),
          StreamNotFound: notFound,
          StreamGone: unavailable,
          StorageFault: readFault,
          TransportFault: readFault,
        }),
      );

      // A trim or compact removed messages that the rows have not applied. Start again from
      // "-1", which reads the head and then the newer messages (`REF-2gjr5p`). This runs in the
      // owner's transaction, so no reader sees the rows between the clear and the tail.
      if (Option.isNone(read)) {
        yield* store.clearRows(address.id);
        state = empty;
        continue;
      }

      const page = read.value;

      // A read that does not advance would loop for ever.
      if (
        state.applied_offset !== START &&
        Offset.compare(page.nextOffset, state.applied_offset) <= 0
      )
        return yield* unavailable();

      const { head } = yield* apply(
        store,
        address.id,
        state,
        Array.map(page.messages, (item) => new TextDecoder().decode(item.data)),
      );

      state = { ...head, applied_offset: page.nextOffset };
    }

    return yield* store.saveHead(address.id, state);
  }).pipe(
    Effect.catchTag("SqlError", sqlFault(address.id)),
    Effect.asVoid,
    Effect.withSpan("StateTable.sync"),
  );

const applySlice = <R>(
  address: Raw<R>,
  slice: Slice<string>,
): Effect.Effect<void, ProjectionFault, StorageOwner | R> =>
  Effect.gen(function* () {
    const store = yield* writer(address.id);
    const stored = yield* store.head(address.id, true);

    if (
      (Option.isSome(stored) && stored.value.applied_offset === slice.from) ||
      // A checkpoint from 0.17 starts at the zero offset instead of "-1".
      (Option.isNone(stored) && (slice.from === START || slice.from === ZERO_OFFSET))
    ) {
      if (Option.isNone(stored)) yield* store.clearRows(address.id);

      const { head, reset } = yield* apply(
        store,
        address.id,
        Option.getOrElse(stored, () => empty),
        slice.items,
      );

      yield* store.saveHead(address.id, { ...head, applied_offset: slice.nextOffset });

      // An application can append a `reset`, and a compact in 0.21.0 stored one. Other code can
      // read the table between two units, so the unit that clears the rows also applies the rest
      // of the stream.
      if (reset && !slice.upToDate) yield* synchronize(address);
    } else yield* synchronize(address);
  }).pipe(
    Effect.catchTag("SqlError", sqlFault(address.id)),
    Effect.withSpan("StateTable.applySlice"),
  );

/**
 * Sync the table to the tail, then read every row of `collections` and the offset, in one
 * transaction. The rows keep their stored JSON. `open` says that the stream is inside a snapshot.
 */
const storedSnapshot = <C extends DurableState.Collections, R>(address: Raw<R>, collections: C) =>
  Effect.gen(function* () {
    yield* synchronize(address);
    const store = yield* currentStore;
    const head = Option.getOrElse(yield* store.head(address.id, false), () => empty);

    const offset = yield* knownOffset(head.applied_offset, {
      phase: "read",
      what: `The applied offset of ${address.id}`,
    });

    const rows = yield* Effect.forEach(declaredNames(collections), (type) =>
      Effect.map(store.list(address.id, type, {}), (found) =>
        Array.map(found, (row) => ({ type, key: row.row_key, json: row.value })),
      ),
    );

    return { offset, open: head.snapshot_open !== 0, rows: Array.flatten(rows) };
  }).pipe(Effect.catchTag("SqlError", sqlFault(address.id)), (body) =>
    Effect.flatMap(StorageOwner, (owner) => inOwnerTransaction(owner)(body)),
  );

/** The names of the declared collections. */
const declaredNames = <C extends DurableState.Collections>(
  collections: C,
): ReadonlyArray<keyof C & string> => Record.keys(collections);

/** Keyset pages are not snapshots. Follow changes from the first page's offset. */
export interface ListOptions {
  readonly after?: string | undefined;
  readonly limit?: number | undefined;
}

/** Bound reads keep `SqlError` in their errors. Only SQL backends fail with it. */
type ReadError = SqlError.SqlError;

/** One row of a `Snapshot`, narrowed by its `type`, the collection name. */
export type SnapshotRow<C extends DurableState.Collections> = {
  readonly [K in keyof C & string]: {
    readonly type: K;
    readonly key: string;
    readonly value: C[K]["schema"]["Type"];
  };
}[keyof C & string];

/** Every row of a State stream at one offset. */
export interface Snapshot<C extends DurableState.Collections> {
  /** The tail that the rows reflect. Follow the State stream from here. */
  readonly offset: Offset;
  /** The rows, by collection and then in key order. */
  readonly rows: ReadonlyArray<SnapshotRow<C>>;
  /**
   * True when the stream has a `snapshot-start` with no `snapshot-end` yet. The rows can then
   * hold some that its `snapshot-end` removes, which a reader that follows from `offset` misses.
   */
  readonly open: boolean;
}

/** A State stream bound to its params: a bound projection, plus the row reads and `sync`. */
export interface Bound<C extends DurableState.Collections, R> {
  readonly id: string;
  readonly generation: number;
  readonly params: Record<string, string>;
  /** The State stream, read as stored JSON text. */
  readonly inputs: { readonly state: Streamsy.Address<string, R> };
  /** The frontier stream from `define`'s `frontier` option, if any. */
  readonly accepted?: Streamsy.Address<Frontier.Event, R>;
  /** A `process` path in the storage owner's transaction. */
  readonly writePath: WritePath<StorageOwner>;
  readonly process: (
    batch: Slices<{ readonly state: Streamsy.Address<string, R> }>,
  ) => Effect.Effect<void, ProjectionFault, StorageOwner | R>;
  /**
   * After a trim or compact below the table's offset, the runner reads the State stream from
   * "-1" and the table starts again from there (`REF-2gjr5p`).
   */
  readonly onOffsetGone: { readonly state: "restart" };
  /** The row of `key`. `value` is undefined when the row is absent. */
  readonly get: <K extends keyof C & string>(
    collection: K,
    key: string,
  ) => Effect.Effect<
    { readonly offset: InputOffset; readonly value: C[K]["schema"]["Type"] | undefined },
    Schema.SchemaError | ReadError,
    StorageOwner | C[K]["schema"]["DecodingServices"]
  >;
  /** The rows of `keys` that exist, by key. */
  readonly getMany: <K extends keyof C & string>(
    collection: K,
    keys: ReadonlyArray<string>,
  ) => Effect.Effect<
    { readonly offset: InputOffset; readonly rows: ReadonlyMap<string, C[K]["schema"]["Type"]> },
    Schema.SchemaError | ReadError,
    StorageOwner | C[K]["schema"]["DecodingServices"]
  >;
  /** The rows in key order. `next` is the last key of a full page. */
  readonly list: <K extends keyof C & string>(
    collection: K,
    options?: ListOptions,
  ) => Effect.Effect<
    {
      readonly offset: InputOffset;
      readonly rows: ReadonlyArray<{
        readonly key: string;
        readonly value: C[K]["schema"]["Type"];
      }>;
      readonly next: string | undefined;
    },
    ProjectionFault | Schema.SchemaError | ReadError,
    StorageOwner | C[K]["schema"]["DecodingServices"]
  >;
  /** The stream offset that the rows reflect. */
  // oxlint-disable-next-line effecttsgo/lazy-effect -- Every member of a bound table is a call, so each call gets its own span.
  readonly offset: () => Effect.Effect<InputOffset, ReadError, StorageOwner>;
  /** Apply the stream from the head of the table to its tail, in the caller's transaction. */
  // oxlint-disable-next-line effecttsgo/lazy-effect -- Every member of a bound table is a call, so each call gets its own span.
  readonly sync: () => Effect.Effect<void, ProjectionFault, StorageOwner | R>;
  /** Call `sync`, then read every row and the offset, in one transaction. */
  // oxlint-disable-next-line effecttsgo/lazy-effect -- Every member of a bound table is a call, so each call gets its own span.
  readonly snapshot: () => Effect.Effect<
    Snapshot<C>,
    ProjectionFault | Schema.SchemaError,
    StorageOwner | R | DurableState.CollectionsDecodingServices<C>
  >;
}

/**
 * The declaration of a State table. Runners and `attach` take it like any declaration. A table
 * of a singleton State stream has `singleton`; one with params has `at(params)` and `resolve`.
 */
export type Declaration<
  Codecs extends StreamRoute.ParamCodecs,
  C extends DurableState.Collections,
  R,
> = Omit<DeclarationCore<Codecs>, "inputs" | "parse"> & {
  readonly inputs: { readonly state: State<Codecs, C, R> };
  readonly parse: (id: string) => Option.Option<StreamRoute.Params<Codecs>>;
} & DeclarationBindings<Codecs, Bound<C, R>>;

/** The address of a `Streamsy.state` class with collections `C`, served by `R`. */
type StateBound<C extends DurableState.Collections, R> = StreamAddress.StateAddress<C> &
  Streamsy.Address<
    DurableState.CollectionsEvent<C>,
    R,
    DurableState.CollectionsDecodingServices<C>,
    DurableState.CollectionsEncodingServices<C>
  >;

/**
 * A `Streamsy.state` class with param codecs `Codecs` and collections `C`, served by `R`. It
 * binds with `address(params)`, which ignores `params` on a singleton State stream.
 */
type State<Codecs extends StreamRoute.ParamCodecs, C extends DurableState.Collections, R> = Omit<
  StreamRoute.StateRoute<StreamRoute.Params<Codecs>, C>,
  "address"
> &
  Streamsy.Any & {
    readonly paramCodecs: Codecs;
  } & Bindable<StreamRoute.Params<Codecs>, StateBound<C, R>>;

/** Decode the stored JSON of one row of `collection`. */
const valueReader =
  <C extends DurableState.Collections>(collections: C) =>
  <K extends keyof C & string>(
    collection: K,
    json: string,
  ): Effect.Effect<
    C[K]["schema"]["Type"],
    Schema.SchemaError,
    C[K]["schema"]["DecodingServices"]
  > => {
    const entry = collections[collection];

    // The compiler rejects an undeclared collection, so this is a defect.
    if (entry === undefined)
      return Effect.die(new RangeError(`Unknown State collection ${collection}`));

    return decodeRow<
      C[K]["schema"]["Type"],
      C[K]["schema"]["Encoded"],
      C[K]["schema"]["DecodingServices"],
      C[K]["schema"]["EncodingServices"]
    >(entry.schema, json);
  };

const reads = <C extends DurableState.Collections>(
  id: string,
  collections: C,
): Pick<Bound<C, never>, "get" | "getMany" | "list" | "offset"> => {
  const readValue = valueReader(collections);

  return {
    offset: Effect.fn("StateTable.offset")(function* () {
      return yield* appliedOffset(yield* currentStore, id);
    }),
    get: Effect.fn("StateTable.get")(function* <K extends keyof C & string>(
      collection: K,
      key: string,
    ) {
      const store = yield* currentStore;
      const offset = yield* appliedOffset(store, id);

      const row = Option.isSome(store.unstorable(collection, key))
        ? Option.none()
        : yield* store.value(id, collection, key);

      return {
        offset,
        value: Option.isNone(row) ? undefined : yield* readValue(collection, row.value),
      };
    }),
    getMany: Effect.fn("StateTable.getMany")(function* <K extends keyof C & string>(
      collection: K,
      keys: ReadonlyArray<string>,
    ) {
      const store = yield* currentStore;
      const offset = yield* appliedOffset(store, id);
      const rows = new Map<string, C[K]["schema"]["Type"]>();

      for (const [key, value] of yield* storedValues(store, id, collection, keys))
        rows.set(key, yield* readValue(collection, value));

      return { offset, rows };
    }),
    list: Effect.fn("StateTable.list")(function* <K extends keyof C & string>(
      collection: K,
      options: ListOptions = {},
    ) {
      if (
        options.limit !== undefined &&
        (!Number.isSafeInteger(options.limit) || options.limit <= 0)
      )
        return yield* Effect.die(
          new RangeError(
            `StateTable list option limit must be a positive safe integer, got ${String(options.limit)}`,
          ),
        );
      const store = yield* currentStore;
      const offset = yield* appliedOffset(store, id);
      const found = yield* store.list(id, collection, options);

      const rows = yield* Effect.forEach(found, (row) =>
        Effect.map(readValue(collection, row.value), (value) => ({ key: row.row_key, value })),
      );

      return {
        offset,
        rows,
        next:
          options.limit !== undefined && rows.length === options.limit
            ? rows[rows.length - 1]?.key
            : undefined,
      };
    }),
  };
};

const readSnapshot = <C extends DurableState.Collections, R>(address: Raw<R>, collections: C) => {
  const readValue = valueReader(collections);

  return Effect.fn("StateTable.snapshot")(function* () {
    const { offset, open, rows } = yield* storedSnapshot(address, collections);

    const decoded = yield* Effect.forEach(rows, ({ type, key, json }) =>
      Effect.map(readValue(type, json), (value): SnapshotRow<C> => ({ type, key, value })),
    );

    return { offset, open, rows: decoded };
  });
};

/** The collections of a bound table, for `unit`. */
const TableCollections = Symbol.for("@streamsy/projection/internal/StateTableCollections");

/** Private: tests read a memory store's committed rows through the owner's row store. */
const TableStore = Symbol.for("@streamsy/projection/internal/StateTableStore");

/** A State stream's declaration, kept current by the ordinary projection runners. */
export function define<
  Codecs extends StreamRoute.ParamCodecs,
  C extends DurableState.Collections,
  R,
  W extends FrontierStream | undefined = undefined,
>(
  state: State<Codecs, C, R>,
  options: {
    /**
     * A frontier stream that gets one row for the State stream at each applied offset, and the
     * frontier rows that the State stream carries.
     */
    readonly frontier?: W & OneWithin<Codecs, W>;
  } = {},
): Declaration<Codecs, C, R | FrontierServices<W>> {
  const id = `state-table/${state.key}`;
  rejectProjectionVersion(id, options);
  rejectAccepted(id, options);

  validateFrontier(options.frontier, {
    params: state.paramCodecs,
    inputTemplates: [state.template],
  });

  const tablePath = writePath<StorageOwner>("process", true);

  // `declare` gives the identity and the param encoding. The input and `parse` are set
  // below, because `declare` types its inputs without their schema services.
  const declaration = declare(
    { id, params: state.paramCodecs, inputs: {} },
    ({ decoded, ...key }): Bound<C, R | FrontierServices<W>> => {
      const address = bindDeclaration(state, decoded);

      // Keep the same State stream and service, but retain raw JSON for schema-independent apply.
      const raw = Object.assign(StreamAddress.json(address.id, { schema: Schema.String }), {
        stream: address.stream,
        codec: Schema.String,
      });

      // Hidden, so that a frontier stream forwards the frontier rows of the raw State stream.
      Object.defineProperty(raw, RawCollections, { value: state.collections });

      const accepted =
        options.frontier === undefined ? undefined : bindDeclaration(options.frontier, decoded);

      if (accepted?.id === address.id)
        throw new RangeError("A frontier stream may not name an input stream");

      const bound: Bound<C, R | FrontierServices<W>> = {
        ...key,
        accepted,
        inputs: { state: raw },
        writePath: tablePath,
        process: (batch) => applySlice(raw, batch.state),
        onOffsetGone: { state: "restart" },
        ...reads(address.id, state.collections),
        sync: () => synchronize(raw),
        snapshot: readSnapshot(raw, state.collections),
      };

      // Hidden, so that the bound table's shape and equality stay as they were.
      return Object.defineProperties(bound, {
        [TableCollections]: { value: state.collections },
        [TableStore]: { value: ownerStore },
      });
    },
    {
      writePath: tablePath,
      ownedOutputs:
        options.frontier === undefined
          ? []
          : [{ name: "frontier", stream: outputService(options.frontier) }],
    },
  );

  return Object.assign(declaration, { inputs: { state }, parse: state.parse });
}

// Structural host contract: projection never imports the http package, whose
// `Http.SnapshotSource` this matches.
/** The current rows of the State streams of one table, for the `snapshots` of `Http.routes`. */
export interface Snapshots<R> {
  readonly snapshot: (id: StreamId) => Effect.Effect<
    Option.Option<{
      readonly offset: Offset;
      readonly rows: ReadonlyArray<{
        readonly type: string;
        readonly key: string;
        readonly value: unknown;
      }>;
    }>,
    StreamsFault,
    R
  >;
}

/**
 * A source of `snapshot=materialized` reads for `Http.routes`. It answers for the State streams
 * of `table`, and gives `None` for another stream, a missing one, or one inside an open snapshot.
 * The rows keep their stored JSON, so no collection schema runs.
 */
export const snapshots = <
  Codecs extends StreamRoute.ParamCodecs,
  C extends DurableState.Collections,
  R,
>(
  table: Declaration<Codecs, C, R>,
): Snapshots<StorageOwner | R> => {
  const { state } = table.inputs;

  return {
    snapshot: Effect.fn("StateTable.snapshots")(
      function* (id: StreamId) {
        const params = table.parse(id);

        if (Option.isNone(params)) return Option.none();

        const address = bindDeclaration<StreamRoute.Params<Codecs>, Bound<C, R>>(
          table,
          params.value,
        ).inputs.state;

        // A lenient param codec can decode another spelling of the id. That is another stream.
        if (address.id !== id) return Option.none();
        const { offset, open, rows } = yield* storedSnapshot(address, state.collections);

        // SQL text cannot hold a lone surrogate, so the key of such a row is not its message's key.
        if (open || Array.some(rows, ({ key }) => key.includes("\uFFFD"))) return Option.none();

        return Option.some({
          offset,
          rows: Array.map(rows, ({ type, key, json }) => {
            const value: unknown = JSON.parse(json);

            return { type, key, value };
          }),
        });
      },
      (effect, id) =>
        Effect.catchTag(effect, "ProjectionFault", (fault) =>
          // The stream is missing, so the ordinary read has the answer.
          isInputLoss(fault)
            ? Effect.succeedNone
            : Effect.fail(
                isStreamsFault(fault.reason)
                  ? fault.reason
                  : new StorageFault({
                      operation: `StateTable.snapshots ${id}`,
                      message: fault.message,
                      isRetryable: fault.isRetryable,
                      cause: fault,
                    }),
              ),
        ),
    ),
  };
};

const clearIndex = (id: string) =>
  Effect.gen(function* () {
    const store = yield* writer(id);
    yield* store.clearRows(id);
    yield* store.deleteHead(id);
  }).pipe(Effect.catchTag("SqlError", sqlFault(id)));

/** Delete cached rows and their applied offset, even if the State stream has been removed. */
export const clear = Effect.fn("StateTable.clear")(function* <
  C extends DurableState.Collections,
  R,
>(table: Bound<C, R>) {
  const owner = yield* StorageOwner;

  yield* inOwnerTransaction(owner)(clearIndex(table.inputs.state.id));
});

/** Discard the index and replay the State stream atomically, retaining the binding checkpoint. */
export const rebuild = Effect.fn("StateTable.rebuild")(function* <
  C extends DurableState.Collections,
  R,
>(table: Bound<C, R>) {
  const owner = yield* StorageOwner;

  yield* inOwnerTransaction(owner)(
    clearIndex(table.inputs.state.id).pipe(Effect.andThen(table.sync())),
  );
});

/** Append a reset to the State stream. The next table run applies it. */
export const reset = Effect.fn("StateTable.reset")(function* <
  C extends DurableState.Collections,
  R,
>(table: Bound<C, R>) {
  const address = table.inputs.state;
  const { wire } = yield* address.stream;
  // The table's input codec is raw JSON; a control-only State address uses core's encoder.
  const state = StreamAddress.state(address.id, { collections: {} });

  return yield* Streams.append(state, [DurableState.reset()]).pipe(
    Effect.provideService(StreamsWriter, wire),
  );
});

/** The rows of one State stream as one unit sees them, and the changes the unit makes. */
export interface UnitRows<C extends DurableState.Collections> {
  /** Read the stored rows of these keys into the unit, 50 keys for each query. */
  readonly load: (
    collection: keyof C & string,
    keys: Iterable<string>,
  ) => Effect.Effect<void, ProjectionFault, StorageOwner>;
  /** The unit's own last write of the key, or else the stored row. A removed key gives undefined. */
  readonly get: <K extends keyof C & string>(
    collection: K,
    key: string,
  ) => Effect.Effect<
    C[K]["schema"]["Type"] | undefined,
    ProjectionFault,
    StorageOwner | C[K]["schema"]["DecodingServices"]
  >;
  /** Record an upsert. False when the row equals what `get` returns, and then nothing is recorded. */
  readonly upsert: <K extends keyof C & string>(
    collection: K,
    row: C[K]["schema"]["Type"],
    options?: { readonly headers?: DurableState.ChangeHeaders },
  ) => Effect.Effect<boolean, ProjectionFault, StorageOwner | C[K]["schema"]["EncodingServices"]>;
  /** Record a delete. False when the key has no row, and then nothing is recorded. */
  readonly remove: (
    collection: keyof C & string,
    key: string,
    options?: { readonly headers?: DurableState.ChangeHeaders },
  ) => Effect.Effect<boolean, ProjectionFault, StorageOwner>;
  /** The recorded changes in call order. Return them under the output's name. */
  readonly changes: () => ReadonlyArray<DurableState.Entry<C>>;
}

/** What the unit knows of one key: the canonical JSON, or undefined for no row. */
interface Known {
  readonly json: string | undefined;
  value?: unknown;
}

const unitFault = (reason: ProjectionFaultReason) =>
  new ProjectionFault({ phase: "handler", reason });

/** The unit's map key for one row. */
const rowId = (collection: string, key: string) => `${collection}\u0000${key}`;

const isBoundTable = <C extends DurableState.Collections, R>(
  table: Bound<C, R>,
): table is Bound<C, R> & { readonly [TableCollections]: C } =>
  Predicate.hasProperty(table, TableCollections);

/**
 * Create a missing unwrapped output, call `sync`, and open the unit's rows. Call it once
 * for each unit, inside a `transaction: true` handler, and return `changes()`.
 */
export const unit = Effect.fn("StateTable.unit")(function* <C extends DurableState.Collections, R>(
  table: Bound<C, R>,
) {
  // The compiler accepts only bound tables, so a hand-built one is a defect.
  if (!isBoundTable(table))
    return yield* Effect.die(new RangeError("StateTable.unit requires a table from define"));
  const collections = table[TableCollections];
  const address = table.inputs.state;
  const id = address.id;
  // Fail before any write when the handler runs outside the owner's transaction.
  const store = yield* writer(id);
  const { wire } = yield* address.stream;
  const managed = yield* TransactionGenerationOutputs;

  const generationBound =
    managed !== undefined &&
    Array.some([...managed.values()], (output) => output.address.id === id);

  if (!generationBound)
    yield* wire
      .create(id, { contentType: address.contentType })
      .pipe(
        Effect.mapError((cause) => unitFault(outputReason(`Cannot write output ${id}`, cause))),
      );

  yield* table
    .sync()
    .pipe(
      Effect.mapError((cause) =>
        generationBound && isInputLoss(cause)
          ? unitFault(new OutputRejected({ message: `Cannot write output ${id}`, cause }))
          : cause,
      ),
    );

  const known = new Map<string, Known>();
  const entries: Array<DurableState.Entry<C>> = [];

  const collectionOf = <K extends keyof C & string>(collection: K): C[K] => {
    const entry = collections[collection];

    // The compiler rejects an undeclared collection, so this is a defect.
    if (entry === undefined) throw new RangeError(`Unknown State collection ${collection}`);

    return entry;
  };

  const read = (collection: string, keys: ReadonlyArray<string>) =>
    storedValues(store, id, collection, keys).pipe(
      Effect.mapError((cause) => unitFault(storageFault("stateTable.values")(cause))),
      Effect.map((found) => {
        for (const key of keys) known.set(rowId(collection, key), { json: found.get(key) });
      }),
    );

  const current = (collection: string, key: string) =>
    Effect.gen(function* () {
      const found = known.get(rowId(collection, key));

      if (found !== undefined) return found;
      yield* read(collection, [key]);

      return known.get(rowId(collection, key)) ?? { json: undefined };
    });

  const rows: UnitRows<C> = {
    load: (collection, keys) =>
      Effect.suspend(() => {
        const missing = Array.filter(
          [...new Set(keys)],
          (key) => !known.has(rowId(collection, key)),
        );

        return missing.length === 0 ? Effect.void : read(collection, missing);
      }),
    get: <K extends keyof C & string>(collection: K, key: string) =>
      Effect.gen(function* () {
        type Row = C[K]["schema"];

        const schema: Row = collectionOf(collection).schema;
        const found = yield* current(collection, key);

        if (found.json === undefined) return undefined;

        if (!("value" in found))
          found.value = yield* decodeRow<
            Row["Type"],
            Row["Encoded"],
            Row["DecodingServices"],
            Row["EncodingServices"]
          >(schema, found.json).pipe(
            Effect.mapError((cause) =>
              unitFault(
                new InvalidRecord({ message: `Row ${key} of ${id} does not decode`, cause }),
              ),
            ),
          );

        return found.value;
      }),
    upsert: <K extends keyof C & string>(
      collection: K,
      row: C[K]["schema"]["Type"],
      options: { readonly headers?: DurableState.ChangeHeaders } = {},
    ) =>
      Effect.gen(function* () {
        type Row = C[K]["schema"];

        const entry = collectionOf(collection);
        const schema: Row = entry.schema;
        const field: PropertyKey = entry.key;
        const key = Predicate.hasProperty(row, field) ? String(row[field]) : "undefined";
        const before = yield* current(collection, key);

        const after = yield* encodeRow<
          Row["Type"],
          Row["Encoded"],
          Row["DecodingServices"],
          Row["EncodingServices"]
        >(schema, row).pipe(
          Effect.mapError((cause) =>
            unitFault(new EncodeFault({ message: `Cannot encode row ${key} of ${id}`, cause })),
          ),
        );

        // The table stores canonical JSON, so equal strings mean an unchanged row.
        if (after === before.json) return false;
        known.set(rowId(collection, key), { json: after, value: row });
        entries.push(DurableState.upsert(collection, row, options));

        return true;
      }),
    remove: (collection, key, options = {}) =>
      Effect.gen(function* () {
        const before = yield* current(collection, key);

        if (before.json === undefined) return false;
        known.set(rowId(collection, key), { json: undefined });
        entries.push(DurableState.remove(collection, key, options));

        return true;
      }),
    changes: () => [...entries],
  };

  return rows;
});
