import { Array, Data, Predicate, Record, Schema, type Types } from "effect";
import type { StartOffset } from "../protocol/options.ts";
import { wireChangeCodec, wireControlCodec } from "./state-wire.ts";

/** Omit `offset` and `txid` rather than setting them to `undefined`. */
export interface EventHeaders {
  readonly operation: "upsert" | "delete";
  readonly offset?: string;
  readonly txid?: string;
  readonly timestamp?: string;
  readonly from?: string;
}

export interface UpsertEvent<A, Type extends string = string> {
  readonly type: Type;
  readonly key: string;
  readonly value: A;
  readonly headers: EventHeaders & { readonly operation: "upsert" };
}

export interface DeleteEvent<A, Type extends string = string> {
  readonly type: Type;
  readonly key: string;
  readonly old_value?: A;
  readonly headers: EventHeaders & { readonly operation: "delete" };
}

/** A change event consumed by `@durable-streams/state`, narrowed by its `type`. */
export type ChangeEvent<A, Type extends string = string> =
  | UpsertEvent<A, Type>
  | DeleteEvent<A, Type>;

type EncodedChangeEvent<A, Type extends string = string> =
  | (Omit<UpsertEvent<A, Type>, "headers"> & {
      readonly headers: Omit<EventHeaders, "operation"> & {
        readonly operation: "insert" | "update" | "upsert";
      };
    })
  | DeleteEvent<A, Type>;

/** The control signals of the Durable State protocol (STATE-PROTOCOL.md section 4.2). */
export type ControlName = "snapshot-start" | "snapshot-end" | "reset";

/**
 * A control message of a Durable State stream. It has no `type` or `key`.
 * `snapshot-start` and `snapshot-end` mark a run of changes that is a complete
 * snapshot. `reset` tells a reader to clear its materialized state. Omit
 * `offset` rather than setting it to `undefined`.
 */
export interface Control {
  readonly headers: {
    readonly control: ControlName;
    readonly offset?: string;
  };
}

/** One item of a Durable State stream: a change of one collection or a control. */
export type Event<A, Type extends string = string> = ChangeEvent<A, Type> | Control;

/** The value fields that may serve as a Durable State key. */
export type Key<A> = {
  [K in keyof A]-?: A[K] extends string | number ? K : never;
}[keyof A];

/** One collection of a Durable State stream: its value schema and the value field used as the key. */
export interface Collection<A, I, RD, RE, KeyField extends Key<A> = Key<A>> {
  readonly schema: Schema.Codec<A, I, RD, RE>;
  readonly key: KeyField;
}

/** Collections keyed by the `type` that names them on the wire. */
export type Collections = Record<string, Collection<any, any, any, any, any>>;

/**
 * Each `key` must name a string or number field of its own collection's value.
 * A mismatch reports on the `key` property of the offending collection.
 */
export type ValidCollections<C extends Collections> = {
  readonly [K in keyof C]: C[K]["key"] extends Key<C[K]["schema"]["Type"]>
    ? C[K]
    : { readonly key: Key<C[K]["schema"]["Type"]> };
};

/** The union of change events across every collection, discriminated by `type`. */
export type CollectionsChange<C extends Collections> = {
  [K in keyof C & string]: ChangeEvent<C[K]["schema"]["Type"], K>;
}[keyof C & string];

export type CollectionsEncodedChange<C extends Collections> = {
  [K in keyof C & string]: EncodedChangeEvent<C[K]["schema"]["Encoded"], K>;
}[keyof C & string];

/** The items of a State address: the change events of its collections, plus controls. */
export type CollectionsEvent<C extends Collections> = CollectionsChange<C> | Control;

export type CollectionsEncodedEvent<C extends Collections> = CollectionsEncodedChange<C> | Control;

export type CollectionsDecodingServices<C extends Collections> =
  C[keyof C]["schema"]["DecodingServices"];

export type CollectionsEncodingServices<C extends Collections> =
  C[keyof C]["schema"]["EncodingServices"];

/**
 * A codec for the upsert and delete change events of one collection.
 * `StreamAddress.state` composes one of these per collection. Omit optional
 * headers instead of setting them to `undefined`.
 */
export function changeCodec<A, I, RD, RE, const Type extends string>(options: {
  readonly schema: Schema.Codec<A, I, RD, RE>;
  readonly type: Type;
}): Schema.Codec<ChangeEvent<A, Type>, EncodedChangeEvent<I, Type>, RD, RE> {
  return wireChangeCodec(Schema.Literal(options.type), options.schema, options.type);
}

/** The codec for a State control message. It needs no services. */
export const controlCodec: Schema.Codec<Control> = wireControlCodec;

/** True for a control message. A change has `headers.operation` and no `headers.control`. */
export const isControl = <E extends Event<unknown>>(event: E): event is Extract<E, Control> =>
  Predicate.hasProperty(event.headers, "control");

/** True for an upsert or delete change. */
export const isChange = <E extends Event<unknown>>(event: E): event is Exclude<E, Control> =>
  !isControl(event);

/** True for an upsert change, with its value available. */
export const isUpsert = <E extends Event<unknown>>(
  event: E,
): event is Extract<E, UpsertEvent<unknown>> =>
  isChange(event) && event.headers.operation === "upsert";

const makeControl = (name: ControlName, options: { readonly offset?: StartOffset }): Control => ({
  headers:
    options.offset === undefined ? { control: name } : { control: name, offset: options.offset },
});

/** A `reset` control. A reader should clear its materialized state and apply what follows. */
export const reset = (options: { readonly offset?: StartOffset } = {}): Control =>
  makeControl("reset", options);

/** A `snapshot-start` control. The changes up to `snapshot-end` form a complete snapshot. */
export const snapshotStart = (options: { readonly offset?: StartOffset } = {}): Control =>
  makeControl("snapshot-start", options);

/** A `snapshot-end` control. It closes the snapshot that `snapshot-start` opened. */
export const snapshotEnd = (options: { readonly offset?: StartOffset } = {}): Control =>
  makeControl("snapshot-end", options);

export interface ChangeHeaders {
  readonly txid?: string;
  readonly timestamp?: string;
  readonly from?: string;
}

type Operation<A, Type extends string> = Data.TaggedEnum<{
  Upsert: { readonly type: Type; readonly value: A; readonly headers?: ChangeHeaders };
  Delete: {
    readonly type: Type;
    readonly key: string | number;
    readonly oldValue?: A;
    readonly headers?: ChangeHeaders;
  };
}>;

interface Operations extends Data.TaggedEnum.WithGenerics<2> {
  readonly taggedEnum: Operation<this["A"], this["B"] & string>;
}

const operations = Data.taggedEnum<Operations>();

export type Upsert<A, Type extends string = string> = Data.TaggedEnum.Value<
  Operation<A, Type>,
  "Upsert"
>;

export type Delete<A, Type extends string = string> = Data.TaggedEnum.Value<
  Operation<A, Type>,
  "Delete"
>;

/** A pending change for one of the collections in `C`. */
export type Change<C extends Collections> = {
  [K in keyof C & string]: Upsert<C[K]["schema"]["Type"], K> | Delete<C[K]["schema"]["Type"], K>;
}[keyof C & string];

/**
 * One entry for `changes`: a pending change, or a State control such as
 * `DurableState.reset()`.
 */
export type Entry<C extends Collections> = Change<C> | Control;

const isOperation = <C extends Collections>(entry: Entry<C>): entry is Change<C> =>
  Predicate.isTagged(entry, "Upsert") || Predicate.isTagged(entry, "Delete");

/** Describe an upsert into a collection. The key is read from the value. */
export const upsert = <const Type extends string, A>(
  type: Type,
  value: A,
  options: { readonly headers?: ChangeHeaders } = {},
): Upsert<A, Type> => operations.Upsert({ type, value, ...options });

/** Describe a delete from a collection by key. An `oldValue` is written as `old_value`. */
export const remove = <const Type extends string, A = never>(
  type: Type,
  key: string | number,
  options: { readonly oldValue?: A; readonly headers?: ChangeHeaders } = {},
): Delete<NoInfer<A>, Type> => operations.Delete({ type, key, ...options });

/**
 * The key as a string. A null, undefined or empty key gives `""`, which the State codec rejects
 * when the change is encoded, so `append` fails with `EncodeFault`.
 */
const keyOf = (raw: string | number | null | undefined): string =>
  raw === null || raw === undefined ? "" : String(raw);

/** Read the key field of a value. `Key` limits the field to strings and numbers. */
const readKey = <A>(field: Key<A>, value: A): string => String(value[field] ?? "");

/**
 * Stamp Durable State changes with their key and headers. `source` gives the
 * collections: a `Streamsy.state` class, a bound State address, or a
 * `StreamAddress.state` address. With an `offset`, each change gets that offset
 * and a default txid of `<offset>:<index>`. A control entry passes through. It
 * gets the `offset` only when it has none of its own.
 */
export function changes<C extends Collections>(
  source: { readonly collections: C },
  entries: Array.NonEmptyReadonlyArray<Entry<C>>,
  options?: { readonly offset?: StartOffset },
): Array.NonEmptyReadonlyArray<CollectionsEvent<C>>;
export function changes<C extends Collections>(
  source: { readonly collections: C },
  entries: ReadonlyArray<Entry<C>>,
  options?: { readonly offset?: StartOffset },
): ReadonlyArray<CollectionsEvent<C>>;
export function changes<C extends Collections>(
  source: { readonly collections: C },
  entries: ReadonlyArray<Entry<C>>,
  options: { readonly offset?: StartOffset } = {},
): ReadonlyArray<CollectionsEvent<C>> {
  const { offset } = options;

  return Array.map(entries, (entry, index): CollectionsEvent<C> =>
    isOperation(entry)
      ? stampChange(source.collections, entry, offset, index)
      : stampControl(entry, offset),
  );
}

const stampChange = <C extends Collections>(
  collections: C,
  entry: Change<C>,
  offset: StartOffset | undefined,
  index: number,
): CollectionsChange<C> => {
  const collection = Record.has(collections, entry.type) ? collections[entry.type] : undefined;

  if (collection === undefined) throw new TypeError(`Unknown state collection "${entry.type}"`);
  // Only the three overridable fields are read from the entry, so a wider
  // value cannot replace `offset` and an explicit `undefined` cannot drop `txid`.
  const override = entry.headers ?? {};
  const txid = override.txid ?? (offset === undefined ? undefined : `${offset}:${index}`);
  const headers: Types.Mutable<Omit<EventHeaders, "operation">> = {};

  if (offset !== undefined) headers.offset = offset;

  if (txid !== undefined) headers.txid = txid;

  if (override.timestamp !== undefined) headers.timestamp = override.timestamp;

  if (override.from !== undefined) headers.from = override.from;

  if (Predicate.isTagged(entry, "Upsert")) {
    const key = readKey(collection.key, entry.value);

    return {
      type: entry.type,
      key,
      value: entry.value,
      headers: { operation: "upsert", ...headers },
    };
  }

  const key = keyOf(entry.key);

  return entry.oldValue === undefined
    ? { type: entry.type, key, headers: { operation: "delete", ...headers } }
    : {
        type: entry.type,
        key,
        old_value: entry.oldValue,
        headers: { operation: "delete", ...headers },
      };
};

const stampControl = (entry: Control, offset: StartOffset | undefined): Control =>
  offset === undefined || entry.headers.offset !== undefined
    ? entry
    : { headers: { control: entry.headers.control, offset } };

/** The rows of one collection, by State key. */
export type Rows<C extends Collections> = {
  readonly [K in keyof C & string]: ReadonlyMap<string, C[K]["schema"]["Type"]>;
};

/**
 * The materialized state of a Durable State stream: the latest row for each key
 * of each collection. `snapshot` holds the keys seen since an open
 * `snapshot-start`, and is `undefined` outside a snapshot.
 */
export interface Materialized<C extends Collections> {
  readonly rows: Rows<C>;
  readonly snapshot: ReadonlySet<string> | undefined;
}

/** A row key that is unique across collections, for snapshot bookkeeping. */
const snapshotKey = (type: string, key: string): string => `${type}\u0000${key}`;

/** Empty materialized state for the collections of `address`. */
export function materialized<C extends Collections>(address: {
  readonly collections: C;
}): Materialized<C> {
  const rows: Record<string, ReadonlyMap<string, unknown>> = {};

  for (const type of Record.keys(address.collections)) rows[type] = new Map();

  // SAFETY: the loop writes one empty map under each collection name of `C`.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The invariant is stated in the comment above.
  return { rows: rows as Rows<C>, snapshot: undefined };
}

/**
 * Fold State events into materialized state, with the State protocol rules:
 *
 * - `upsert` sets the row of its key, and `delete` removes it.
 * - `reset` clears every collection.
 * - `snapshot-end` removes each row that no change since `snapshot-start` named.
 *   A snapshot may span several calls.
 *
 * The input state is not changed. Only the collections that `events` touch are copied.
 */
export function materialize<C extends Collections>(
  state: Materialized<C>,
  events: Iterable<CollectionsEvent<C>>,
): Materialized<C> {
  const rows = new Map<string, Map<string, unknown>>();
  let cleared = false;
  let snapshot = state.snapshot === undefined ? undefined : new Set(state.snapshot);

  const source = (type: string): ReadonlyMap<string, unknown> | undefined =>
    cleared ? undefined : Record.has(state.rows, type) ? state.rows[type] : undefined;

  const writable = (type: string): Map<string, unknown> => {
    const existing = rows.get(type);

    if (existing !== undefined) return existing;
    const copy = new Map(source(type));
    rows.set(type, copy);

    return copy;
  };

  for (const event of events) {
    if (isControl(event)) {
      const control = event.headers.control;

      if (control === "reset") {
        cleared = true;
        rows.clear();
        snapshot = undefined;
      } else if (control === "snapshot-start") snapshot = new Set();
      else if (snapshot !== undefined) {
        const seen = snapshot;

        for (const type of Record.keys(state.rows)) {
          const table = writable(type);

          for (const key of Array.fromIterable(table.keys()))
            if (!seen.has(snapshotKey(type, key))) table.delete(key);
        }

        snapshot = undefined;
      }

      continue;
    }

    const table = writable(event.type);

    if (isUpsert(event)) {
      table.set(event.key, event.value);
      snapshot?.add(snapshotKey(event.type, event.key));
    } else {
      table.delete(event.key);
      snapshot?.delete(snapshotKey(event.type, event.key));
    }
  }

  const next: Record<string, ReadonlyMap<string, unknown>> = {};

  for (const type of Record.keys(state.rows))
    next[type] = rows.get(type) ?? (cleared ? new Map() : state.rows[type]);

  // SAFETY: `next` has one map under each collection name of `state.rows`, and
  // each map holds only values that a change of that collection carried.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The invariant is stated in the comment above.
  return { rows: next as Rows<C>, snapshot };
}
