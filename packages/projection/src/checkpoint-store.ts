import {
  Array,
  Context,
  Effect,
  Layer,
  Option,
  Predicate,
  Record,
  Schema,
  Semaphore,
} from "effect";
import { InputOffset, type OwnerId, type StorageFault, StorageOwner } from "@streamsy/core";
import { OWNER_RECORDS_LIST_UNSUPPORTED, ownerParts } from "@streamsy/core/internal";
import type { InputMap, Slice } from "./batch.ts";
import { inOwnerTransaction } from "./storage-fault.ts";
import {
  ProjectionFault,
  TokenConflict,
  RetiredGeneration,
  IdentityMismatch,
  InvalidRecord,
  UnsupportedComposition,
} from "./fault.ts";
import {
  Counter,
  PendingUnit,
  canonicalParams,
  encodeKey,
  terminalOf,
  type Range,
} from "./unit.ts";
import { START } from "./stored-offset.ts";

export const CheckpointRecord = Schema.Struct({
  identity: Schema.Struct({ inputs: Schema.Record(Schema.String, Schema.String) }),
  /**
   * Input key to accepted offset; the next pass reads after these. Stored as strings and
   * decoded at load, so a 0.17 record loads unchanged.
   */
  inputs: Schema.Record(Schema.String, InputOffset),
  pending: Schema.optionalKey(PendingUnit),
  /** Next process wake, in epoch milliseconds. Absent means no timer. */
  wakeAt: Schema.optionalKey(Counter),
  /** Inputs whose terminal close has already been processed. */
  closed: Schema.optionalKey(Schema.Record(Schema.String, Schema.Boolean)),
  /** The final gone unit committed; only forgetting remains. */
  ended: Schema.optionalKey(Schema.Literal(true)),
  state: Schema.optionalKey(Schema.String),
  adapters: Schema.Struct({
    outputs: Schema.optionalKey(
      Schema.Record(Schema.String, Schema.Struct({ epoch: Counter, nextSeq: Counter })),
    ),
  }),
});

export interface CheckpointRecord extends Schema.Schema.Type<typeof CheckpointRecord> {}

/** Stored value. The version is the compare-and-set token exposed as a string. */
const Envelope = Schema.Struct({ version: Counter, record: CheckpointRecord });

const EnvelopeJson = Schema.fromJsonString(Envelope);

const Tombstone = Schema.Struct({ version: Counter, retired: Schema.Struct({}) });

const TombstoneJson = Schema.fromJsonString(Tombstone);

const StoredJson = Schema.fromJsonString(Schema.Union([Envelope, Tombstone]));

export type RetirementStatus = "retired" | "already-retired";

export interface ProjectionKey {
  readonly id: string;
  readonly generation: number;
  readonly params: Record<string, string>;
}

const CHECKPOINT_NAMESPACE = "streamsy.projection.v1";

// Keep the former slot at "1" to preserve the existing default checkpoint and routed keys.
const STORED_VERSION_SLOT = "1";

const CheckpointKeyJson = Schema.fromJsonString(
  Schema.Tuple([
    Schema.Literal(CHECKPOINT_NAMESPACE),
    Schema.String, // id
    Schema.String, // legacy version slot, including values other than "1"
    Schema.FiniteFromString, // generation
    Schema.fromJsonString(Schema.Record(Schema.String, Schema.String)),
  ]),
);

export const assertCheckpointKeyVersion = (key: ProjectionKey): void => {
  if ("version" in key && key.version !== undefined && key.version !== 1)
    throw new RangeError(`Projection ${key.id}: version was removed from checkpoint keys.`);
};

const keyParts = (key: ProjectionKey) => {
  assertCheckpointKeyVersion(key);

  return [key.id, STORED_VERSION_SLOT, String(key.generation), canonicalParams(key.params)];
};

export const recordKey = (key: ProjectionKey): string =>
  encodeKey([CHECKPOINT_NAMESPACE, ...keyParts(key)]);

/** Token "0" means no record is stored yet. */
const ABSENT_TOKEN = "0";

export interface Loaded {
  readonly record: Option.Option<CheckpointRecord>;
  readonly token: string;
}

/** A binding found by `CheckpointStoreApi.list`. */
export interface ListedBinding {
  readonly generation: number;
  readonly params: Record<string, string>;
}

export interface RoutedStreamRecord {
  readonly output: string;
  readonly streamId: string;
}

/** A binding found by `CheckpointStoreApi.inventory`. */
export interface StoredBinding {
  readonly generation: number;
  readonly params: Record<string, string>;
  /** `live` for a checkpoint, `retired` for a tombstone, `absent` when only route records remain. */
  readonly record: "live" | "retired" | "absent";
  /** The binding's route records: routed outputs and owned generation outputs. */
  readonly streams: ReadonlyArray<RoutedStreamRecord>;
}

/** Access the route inventory in the checkpoint owner's transaction. */
export interface RouteRecords {
  /** Whether this output owns the stream, including after a forget. */
  readonly has: (
    key: ProjectionKey,
    output: string,
    streamId: string,
  ) => Effect.Effect<boolean, ProjectionFault>;
  readonly state: (
    key: ProjectionKey,
    output: string,
    streamId: string,
  ) => Effect.Effect<"absent" | "live" | "forgotten", ProjectionFault>;
  readonly add: (
    key: ProjectionKey,
    output: string,
    streamId: string,
  ) => Effect.Effect<void, ProjectionFault>;
  /** Lists every route record for the key in unspecified order. */
  readonly list: (
    key: ProjectionKey,
  ) => Effect.Effect<ReadonlyArray<RoutedStreamRecord>, ProjectionFault>;
  /**
   * Mark every route record for the key as forgotten. An absent checkpoint can tolerate
   * unsupported listing. With `pointLocks`, the listing takes no lock; each listed record
   * is read again by its key, which locks it, and is marked only when it still exists.
   */
  readonly forget: (
    key: ProjectionKey,
    options?: { readonly ignoreUnsupportedList?: boolean; readonly pointLocks?: boolean },
  ) => Effect.Effect<void, ProjectionFault>;
  readonly clear: (key: ProjectionKey) => Effect.Effect<void, ProjectionFault>;
}

export interface CheckpointStoreApi {
  readonly load: (key: ProjectionKey) => Effect.Effect<Loaded, ProjectionFault>;
  /**
   * Lists each generation and encoded params with a live checkpoint for an id.
   * Reads every stored version slot, including legacy slots. Each pair appears once,
   * in unspecified order.
   */
  readonly list?: (id: string) => Effect.Effect<ReadonlyArray<ListedBinding>, ProjectionFault>;
  /**
   * Lists every binding of an id with a stored record: a checkpoint, a tombstone or a route
   * record. Reads every stored version slot. Each binding appears once, in unspecified order.
   */
  readonly inventory?: (id: string) => Effect.Effect<ReadonlyArray<StoredBinding>, ProjectionFault>;
  /** Generation-owned streams: those that routed outputs open, and owned generation outputs. */
  readonly routes?: RouteRecords;
  /** Compare-and-set inside the owner transaction; returns the new token. */
  readonly compareAndSet: (
    key: ProjectionKey,
    ifToken: string,
    record: CheckpointRecord,
  ) => Effect.Effect<string, ProjectionFault>;
  /** Deletes a live record. Absent keys and tombstones are ignored. */
  readonly remove: (key: ProjectionKey) => Effect.Effect<void, ProjectionFault>;
  /** Replaces a live, absent or undecodable record with a tombstone. */
  readonly retire?: (key: ProjectionKey) => Effect.Effect<RetirementStatus, ProjectionFault>;
  /**
   * The storage owner whose records hold the checkpoints, if the store is on one.
   * The emit kinds create a missing output only on this owner. A wrapper built by
   * spread keeps it.
   */
  readonly owner?: OwnerId;
}

const storageFailure = (phase: ProjectionFault["phase"]) => (cause: StorageFault) =>
  new ProjectionFault({ phase, reason: cause });

/** A listing failure of a range, such as MySQL legacy hashed keys, not a missing `list`. */
export const isUnlistable = (fault: ProjectionFault) =>
  Predicate.isTagged(fault.reason, "UnsupportedComposition");

/**
 * SQL storage fails a write with this operation when the transaction read the key as
 * absent and a concurrent save created it first. That save won the compare-and-set.
 */
const OWNER_RECORD_CONFLICT = "records.conflict";

/** The load that `loadLatest` uses for a store, keyed by its `load`. */
const latestLoads = new WeakMap<CheckpointStoreApi["load"], CheckpointStoreApi["load"]>();

/** Load the latest committed record in a transaction whose snapshot can be older. */
export const loadLatest = (store: CheckpointStoreApi, key: ProjectionKey) =>
  (latestLoads.get(store.load) ?? store.load)(key);

/** One checkpoint store for each owner value, so the store's `load` keeps its identity. */
const ownerStores = new WeakMap<typeof StorageOwner.Service, CheckpointStoreApi>();

/**
 * The checkpoints on a storage owner's records, in its transaction. `transaction: true`
 * and `CheckpointStore.layer` both use it, so they share one place on the owner.
 */
export const ownerCheckpoints = (owner: typeof StorageOwner.Service): CheckpointStoreApi => {
  const cached = ownerStores.get(owner);

  if (cached !== undefined) return cached;
  const { records } = ownerParts(owner);

  const store = fromStore({
    list: (prefix, options) =>
      records.list(prefix, options).pipe(
        Effect.mapError(
          (cause) =>
            new ProjectionFault({
              phase: "load",
              reason:
                cause.operation === OWNER_RECORDS_LIST_UNSUPPORTED
                  ? new UnsupportedComposition({ message: cause.message, cause })
                  : cause,
            }),
        ),
      ),
    read: (key) => records.read(key).pipe(Effect.mapError(storageFailure("load"))),
    write: (key, value) =>
      records.write(key, value).pipe(
        Effect.mapError((cause) =>
          cause.operation === OWNER_RECORD_CONFLICT
            ? new ProjectionFault({
                phase: "checkpoint",
                reason: new TokenConflict({
                  message:
                    "A second writer on the same key likely created the checkpoint first. Use one writer per key: the follower or one run at a time.",
                  cause,
                }),
              })
            : storageFailure("checkpoint")(cause),
        ),
      ),
    remove: (key) => records.remove(key).pipe(Effect.mapError(storageFailure("checkpoint"))),
    withTransaction: inOwnerTransaction(owner),
  });

  const checkpoints: CheckpointStoreApi = { ...store, owner: owner.id };
  ownerStores.set(owner, checkpoints);

  return checkpoints;
};

type EncodedEntries = ReadonlyArray<readonly [key: string, encoded: string]>;

/** Stores each projection's offsets and encoded state in one compare-and-set record. */
export class CheckpointStore extends Context.Service<CheckpointStore, CheckpointStoreApi>()(
  "@streamsy/projection/CheckpointStore",
) {
  /**
   * Checkpoints on the storage owner, in its transaction. Works over every Streamsy
   * storage host, so checkpoints and streams always share one owner.
   */
  static readonly layer: Layer.Layer<CheckpointStore, never, StorageOwner> = Layer.effect(
    this,
    Effect.map(StorageOwner, ownerCheckpoints),
  );
  /** An independent store for rebuilt values and tests. It shares no owner with streams. */
  static readonly layerMemory = Layer.effect(
    this,
    Effect.gen(function* () {
      const records = new Map<string, string>();
      const lock = yield* Semaphore.make(1);

      return fromStore({
        list: (prefix) =>
          lock.withPermits(1)(
            Effect.sync(() =>
              Array.filter(Array.fromIterable(records), ([key]) => key.startsWith(prefix)),
            ),
          ),
        read: (key) => Effect.sync(() => Option.fromUndefinedOr(records.get(key))),
        write: (key, value) =>
          Effect.sync(() => {
            records.set(key, value);
          }),
        remove: (key) =>
          Effect.sync(() => {
            records.delete(key);
          }),
        withTransaction: lock.withPermits(1),
      });
    }),
  );
}

/** The encoded seam a checkpoint Layer builds on; both shipped Layers use it. */
export interface EncodedStore {
  /**
   * A snapshot of the stored entries whose keys start with the exact prefix. With
   * `lock: false`, a store whose listing locks rows in a transaction reads without locks.
   */
  readonly list?: (
    prefix: string,
    options?: { readonly lock?: boolean },
  ) => Effect.Effect<EncodedEntries, ProjectionFault>;
  readonly read: (key: string) => Effect.Effect<Option.Option<string>, ProjectionFault>;
  readonly write: (key: string, value: string) => Effect.Effect<void, ProjectionFault>;
  readonly remove: (key: string) => Effect.Effect<void, ProjectionFault>;
  readonly withTransaction: <A, E, R>(
    body: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | ProjectionFault, R>;
}

const decodeStored = (id: string, encoded: string) =>
  Schema.decodeEffect(StoredJson)(encoded).pipe(
    Effect.mapError(
      () =>
        new ProjectionFault({
          phase: "load",
          reason: new InvalidRecord({ message: `Invalid stored record for ${id}` }),
        }),
    ),
  );

const ROUTED_NAMESPACE = "streamsy.projection.routed.v1";

const routeKeyParts = (key: ProjectionKey) => [ROUTED_NAMESPACE, ...keyParts(key)];

const RouteKeyJson = Schema.fromJsonString(
  Schema.Tuple([
    Schema.Literal(ROUTED_NAMESPACE),
    Schema.String,
    Schema.String,
    Schema.String,
    Schema.String,
    Schema.String,
    Schema.String,
  ]),
);

const RouteBindingKeyJson = Schema.fromJsonString(
  Schema.Tuple([
    Schema.Literal(ROUTED_NAMESPACE),
    Schema.String, // id
    Schema.String, // legacy version slot
    Schema.FiniteFromString, // generation
    Schema.fromJsonString(Schema.Record(Schema.String, Schema.String)),
    Schema.String, // output
    Schema.String, // stream id
  ]),
);

const RouteValueJson = Schema.fromJsonString(
  Schema.Struct({ forgotten: Schema.optionalKey(Schema.Literal(true)) }),
);

const FORGOTTEN = '{"forgotten":true}';

const routeSlot = (key: ProjectionKey, output: string, streamId: string) =>
  encodeKey([...routeKeyParts(key), output, streamId]);

const routeRecords = (store: EncodedStore): RouteRecords => {
  const entries = (key: ProjectionKey, options?: { readonly lock?: boolean }) => {
    const prefix = `${encodeKey(routeKeyParts(key)).slice(0, -1)},`;

    return store.list === undefined
      ? Effect.fail(
          new ProjectionFault({
            phase: "checkpoint",
            reason: new UnsupportedComposition({
              message: "This CheckpointStore does not support listing routed outputs",
            }),
          }),
        )
      : store.list(prefix, options);
  };

  return {
    has: (key, output, streamId) =>
      store.read(routeSlot(key, output, streamId)).pipe(Effect.map(Option.isSome)),
    state: (key, output, streamId) =>
      Effect.gen(function* () {
        const encoded = yield* store.read(routeSlot(key, output, streamId));

        if (Option.isNone(encoded)) return "absent";

        const value = yield* Schema.decodeEffect(RouteValueJson, {
          onExcessProperty: "error",
        })(encoded.value).pipe(
          Effect.mapError(
            (cause) =>
              new ProjectionFault({
                phase: "handler",
                reason: new InvalidRecord({
                  message: `Invalid routed output record for ${key.id}: ${output} at ${streamId}`,
                  cause,
                }),
              }),
          ),
        );

        return value.forgotten === true ? "forgotten" : "live";
      }),
    add: (key, output, streamId) => store.write(routeSlot(key, output, streamId), "{}"),
    list: (key) =>
      Effect.flatMap(entries(key), (rows) =>
        Effect.forEach(rows, ([slot]) =>
          Schema.decodeEffect(RouteKeyJson)(slot).pipe(
            Effect.map(([, , , , , output, streamId]) => ({ output, streamId })),
            Effect.mapError(
              (cause) =>
                new ProjectionFault({
                  phase: "checkpoint",
                  reason: new InvalidRecord({
                    message: `Invalid routed output record for ${key.id}`,
                    cause,
                  }),
                }),
            ),
          ),
        ),
      ),
    forget: (key, options) => {
      const pointLocks = options?.pointLocks === true;
      const listed = entries(key, pointLocks ? { lock: false } : undefined);

      // A store without `list` cannot have route records to forget.
      const available = !options?.ignoreUnsupportedList
        ? listed
        : store.list === undefined
          ? Effect.succeed([])
          : listed.pipe(Effect.catchIf(isUnlistable, () => Effect.succeed([])));

      const forgetSlot = (slot: string) => store.write(slot, FORGOTTEN);

      // The read locks a found record by its key. A record deleted since the listing, by a
      // concurrent retire or drop, is skipped, so the forget does not write it back.
      const forgetFound = (slot: string) =>
        Effect.flatMap(store.read(slot), (found) =>
          Option.isSome(found) ? forgetSlot(slot) : Effect.void,
        );

      return Effect.flatMap(available, (rows) =>
        Effect.forEach(rows, ([slot]) => (pointLocks ? forgetFound(slot) : forgetSlot(slot)), {
          discard: true,
        }),
      );
    },
    clear: (key) =>
      Effect.flatMap(entries(key), (rows) =>
        Effect.forEach(rows, ([slot]) => store.remove(slot), { discard: true }),
      ),
  };
};

/**
 * In a MySQL transaction a listing is a locking read, so it sees a record committed since
 * the transaction's REPEATABLE READ snapshot. A plain read of an absent key does not.
 * A range that cannot be listed, because of a legacy hashed key, counts as empty.
 */
const readListed = (store: EncodedStore, key: string) =>
  store.list === undefined
    ? Effect.succeedNone
    : store.list(key).pipe(
        Effect.map((entries) =>
          Array.findFirst(entries, ([stored]) => stored === key).pipe(
            Option.map(([, encoded]) => encoded),
          ),
        ),
        Effect.catchIf(isUnlistable, () => Effect.succeedNone),
      );

const loadRecord = (read: EncodedStore["read"]): CheckpointStoreApi["load"] =>
  Effect.fn("Projection.CheckpointStore.load")(function* (
    key: ProjectionKey,
  ): Effect.fn.Return<Loaded, ProjectionFault> {
    const encoded = yield* read(recordKey(key));

    if (Option.isNone(encoded)) return { record: Option.none(), token: ABSENT_TOKEN };

    const envelope = yield* decodeStored(key.id, encoded.value);

    if ("retired" in envelope)
      return yield* new ProjectionFault({
        phase: "load",
        reason: new RetiredGeneration({
          message: `Generation ${key.generation} of ${key.id} is retired. Raise generation to run it again.`,
        }),
      });

    return { record: Option.some(envelope.record), token: String(envelope.version) };
  });

export const fromStore = (store: EncodedStore): CheckpointStoreApi => {
  const list = Effect.fn("Projection.CheckpointStore.list")(function* (id: string) {
    if (store.list === undefined) return yield* unsupportedBindingList();

    // Replace the closing bracket with a separator after the exact namespace and id.
    const prefix = `${encodeKey([CHECKPOINT_NAMESPACE, id]).slice(0, -1)},`;
    const entries = yield* store.list(prefix);
    const byKey = new Map<string, ListedBinding>();

    for (const [key, encoded] of entries) {
      const [, , , generation, params] = yield* Schema.decodeEffect(CheckpointKeyJson)(key).pipe(
        Effect.mapError(
          (cause) =>
            new ProjectionFault({
              phase: "load",
              reason: new InvalidRecord({ message: `Invalid checkpoint key for ${id}`, cause }),
            }),
        ),
      );

      const stored = yield* decodeStored(id, encoded);

      if ("retired" in stored || stored.record.ended === true) continue;
      byKey.set(`${generation}:${canonicalParams(params)}`, { generation, params });
    }

    return Array.fromIterable(byKey.values());
  });

  const inventory = Effect.fn("Projection.CheckpointStore.inventory")(function* (id: string) {
    if (store.list === undefined) return yield* unsupportedBindingList();

    const invalid = (cause: unknown) =>
      new ProjectionFault({
        phase: "load",
        reason: new InvalidRecord({ message: `Invalid stored key for ${id}`, cause }),
      });

    const byKey = new Map<
      string,
      {
        readonly generation: number;
        readonly params: Record<string, string>;
        record: StoredBinding["record"];
        readonly streams: Map<string, RoutedStreamRecord>;
      }
    >();

    const binding = (generation: number, params: Record<string, string>) => {
      const slot = `${generation}:${canonicalParams(params)}`;
      const found = byKey.get(slot);

      if (found !== undefined) return found;
      const created = { generation, params, record: "absent" as const, streams: new Map() };
      byKey.set(slot, created);

      return created;
    };

    for (const [key, encoded] of yield* store.list(
      `${encodeKey([CHECKPOINT_NAMESPACE, id]).slice(0, -1)},`,
    )) {
      const [, , , generation, params] = yield* Schema.decodeEffect(CheckpointKeyJson)(key).pipe(
        Effect.mapError(invalid),
      );

      // A record that does not decode is still a record that `retire` replaces.
      const stored = Schema.decodeOption(StoredJson)(encoded);
      const entry = binding(generation, params);

      entry.record =
        entry.record !== "live" && Option.isSome(stored) && "retired" in stored.value
          ? "retired"
          : "live";
    }

    for (const [key] of yield* store.list(`${encodeKey([ROUTED_NAMESPACE, id]).slice(0, -1)},`)) {
      const [, , , generation, params, output, streamId] = yield* Schema.decodeEffect(
        RouteBindingKeyJson,
      )(key).pipe(Effect.mapError(invalid));

      binding(generation, params).streams.set(streamId, { output, streamId });
    }

    return Array.map(
      Array.fromIterable(byKey.values()),
      ({ generation, params, record, streams }): StoredBinding => ({
        generation,
        params,
        record,
        streams: Array.fromIterable(streams.values()),
      }),
    );
  });

  const load = loadRecord(store.read);

  latestLoads.set(
    load,
    loadRecord((key) =>
      store.read(key).pipe(Effect.filterOrElse(Option.isSome, () => readListed(store, key))),
    ),
  );

  const compareAndSet = Effect.fn("Projection.CheckpointStore.compareAndSet")(function* (
    key: ProjectionKey,
    ifToken: string,
    record: CheckpointRecord,
  ) {
    return yield* store.withTransaction(
      Effect.gen(function* () {
        const current = yield* load(key);

        if (current.token !== ifToken)
          return yield* new ProjectionFault({
            phase: "checkpoint",
            reason: new TokenConflict({
              message: `Record for ${key.id} changed: expected token ${ifToken}, found ${current.token}. A second writer on the same key is the likely cause. Use one writer per key: the follower or one run at a time.`,
            }),
          });
        const version = Number(ifToken) + 1;

        const encoded = yield* Schema.encodeEffect(EnvelopeJson)({ version, record }).pipe(
          Effect.mapError(
            () =>
              new ProjectionFault({
                phase: "checkpoint",
                reason: new InvalidRecord({ message: `Cannot encode record for ${key.id}` }),
              }),
          ),
        );

        yield* store.write(recordKey(key), encoded);

        return String(version);
      }),
    );
  });

  return {
    list,
    inventory,
    routes: routeRecords(store),
    load,
    compareAndSet,
    remove: (key) =>
      store.withTransaction(
        Effect.gen(function* () {
          const slot = recordKey(key);

          const encoded = yield* store
            .read(slot)
            .pipe(
              Effect.mapError(
                (fault) => new ProjectionFault({ phase: "checkpoint", reason: fault.reason }),
              ),
            );

          // An absent SQL row cannot be locked. Skip DELETE so it can't race a first retire.
          if (Option.isNone(encoded)) return;

          // Forget can still delete a malformed live record.
          const current = Schema.decodeOption(StoredJson)(encoded.value);

          if (Option.isSome(current) && "retired" in current.value) return;

          yield* store.remove(slot);
        }),
      ),
    retire: (key) =>
      store.withTransaction(
        Effect.gen(function* (): Effect.fn.Return<RetirementStatus, ProjectionFault> {
          const slot = recordKey(key);
          const existing = yield* store.read(slot);
          const current = Option.flatMap(existing, Schema.decodeOption(StoredJson));

          if (Option.isSome(current) && "retired" in current.value) return "already-retired";

          const version = Option.isNone(current) ? 1 : current.value.version + 1;

          const encoded = yield* Schema.encodeEffect(TombstoneJson)({ version, retired: {} }).pipe(
            Effect.mapError(
              () =>
                new ProjectionFault({
                  phase: "checkpoint",
                  reason: new InvalidRecord({ message: `Cannot encode tombstone for ${key.id}` }),
                }),
            ),
          );

          yield* store.write(slot, encoded);

          return "retired";
        }),
      ),
  };
};

export const unsupportedBindingList = () =>
  new ProjectionFault({
    phase: "load",
    reason: new UnsupportedComposition({
      message: "This CheckpointStore does not support listing bindings",
    }),
  });

/** What the kernel needs to locate a record; every projection value satisfies it. */
export interface Identity {
  readonly id: string;
  readonly generation: number;
  readonly params: Record<string, string>;
  readonly inputs: InputMap;
}

const identityOf = (inputs: InputMap): Record<string, string> =>
  Record.fromEntries(
    Array.map(Record.toEntries(inputs), ([name, address]) => [
      name,
      encodeKey([address.id, address.contentType]),
    ]),
  );

const sameIdentity = (a: Record<string, string>, b: Record<string, string>): boolean => {
  const keys = Record.keys(a);

  return keys.length === Record.keys(b).length && Array.every(keys, (k) => a[k] === b[k]);
};

/** The stored record, or the unstored initial record for a fresh key. */
export const restore = Effect.fn("Projection.restore")(function* <R>(
  projection: Identity,
  owner: { readonly load: (key: ProjectionKey) => Effect.Effect<Loaded, ProjectionFault, R> },
) {
  const loaded = yield* owner.load(projection);
  const identity = { inputs: identityOf(projection.inputs) };

  if (Option.isNone(loaded.record)) {
    const record: CheckpointRecord = {
      identity,
      inputs: Record.fromEntries(
        Array.map(Record.keys(projection.inputs), (name): [string, InputOffset] => [name, START]),
      ),
      adapters: {},
    };

    return { record, token: loaded.token, loaded };
  }

  if (!sameIdentity(loaded.record.value.identity.inputs, identity.inputs))
    return yield* new ProjectionFault({
      phase: "load",
      reason: new IdentityMismatch({
        message: `Stored inputs differ from the declaration of ${projection.id}`,
      }),
    });

  for (const name of Record.keys(projection.inputs)) {
    if (!Record.has(loaded.record.value.inputs, name))
      return yield* new ProjectionFault({
        phase: "load",
        input: name,
        reason: new InvalidRecord({
          message: `Stored record of ${projection.id} has no offset for ${name}`,
        }),
      });
  }

  return { record: loaded.record.value, token: loaded.token, loaded };
});

/** Accepted offsets after a unit: every read input moves to its `nextOffset`. */
export const advance = (
  inputs: Record<string, InputOffset>,
  ranges: Record<string, { readonly nextOffset: InputOffset }>,
): Record<string, InputOffset> =>
  Record.fromEntries(
    Array.map(Record.toEntries(inputs), ([name, offset]) => [
      name,
      Option.match(Record.get(ranges, name), {
        onNone: () => offset,
        onSome: (range) => range.nextOffset,
      }),
    ]),
  );

/**
 * Inputs that a first read moved off `"-1"` to the stream's real offset with no messages: the
 * start of an empty input. They join the next saved record but form no range, so a unit,
 * a pin and a frontier row see no movement, as when 0.17 started at the zero offset.
 */
export const adoptedStarts = (
  slices: Record<string, Slice<unknown>>,
  counts: Record<string, number>,
): Record<string, Range> =>
  Record.filter(
    Record.map(slices, (slice): Range => ({ from: slice.from, nextOffset: slice.nextOffset })),
    (range, name) => {
      const slice = slices[name]!;

      return (
        range.from === START &&
        range.nextOffset !== START &&
        !Record.has(counts, name) &&
        !slice.closed &&
        slice.gone !== true
      );
    },
  );

/** Advances and terminal outcomes contribute ranges, even when no items were decoded. */
export const rangesOf = (slices: Record<string, Slice<unknown>>): Record<string, Range> =>
  Record.fromEntries(
    Array.map(
      Array.filter(
        Record.toEntries(slices),
        ([, slice]) => slice.from !== slice.nextOffset || slice.closed || slice.gone === true,
      ),
      ([name, slice]): [string, Range] => [
        name,
        { from: slice.from, nextOffset: slice.nextOffset, ...terminalOf(slice) },
      ],
    ),
  );
