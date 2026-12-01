import { enlist } from "@streamsy/core/internal";
import { Array as Arr, Effect, Option, type Order } from "effect";
import { ProjectionFault, UnsupportedComposition } from "./fault.ts";
import type { Head, ListOptions, Store } from "./state-table-store.ts";

interface Row {
  readonly value: string;
  readonly epoch: number;
}

/** collection -> row key -> row */
type Rows = Map<string, Map<string, Row>>;

interface Committed {
  head: Head | undefined;
  readonly rows: Rows;
}

const tombstone = Symbol("@streamsy/projection/StateTableMemory/tombstone");

type Pending = Row | typeof tombstone;

/** One stream's writes in the open unit, applied over the committed rows at commit. */
interface Written {
  /** The committed rows are gone. Only `rows` remain. */
  cleared: boolean;
  /** `undefined` keeps the committed head, `null` deletes it. */
  head: Head | null | undefined;
  readonly rows: Map<string, Map<string, Pending>>;
}

/** Private: the committed rows and head of one stream, for test dumps. */
export const MemoryRows = Symbol.for("@streamsy/projection/internal/StateTableMemoryRows");

/**
 * Compare by code point, which is UTF-8 byte order and SQL's binary collations.
 * JavaScript's `<` compares UTF-16 code units, so it sorts U+1F600 before U+E000.
 */
export const compareCodePoints = (left: string, right: string) => {
  const length = Math.min(left.length, right.length);

  for (let index = 0; index < length; index++) {
    const a = left.charCodeAt(index);
    const b = right.charCodeAt(index);

    if (a !== b) return rank(a) - rank(b);
  }

  return left.length - right.length;
};

/** Code point order as an `Order`, for sorting keys. */
export const byCodePoint: Order.Order<string> = (left, right) => {
  const order = compareCodePoints(left, right);

  return order < 0 ? -1 : order > 0 ? 1 : 0;
};

// Surrogates (U+D800 to U+DFFF) encode code points above U+FFFF, so they sort after U+E000 to U+FFFF.
const rank = (unit: number) =>
  unit >= 0xd800 && unit <= 0xdfff ? unit + 0x2000 : unit >= 0xe000 ? unit - 0x800 : unit;

/** The first index of `keys` that sorts after `after`. */
const upperBound = (keys: ReadonlyArray<string>, after: string) => {
  let first = 0;
  let end = keys.length;

  while (first < end) {
    const mid = Math.floor((first + end) / 2);

    if (compareCodePoints(keys[mid]!, after) <= 0) first = mid + 1;
    else end = mid;
  }

  return first;
};

const unwritable = (id: string) =>
  new ProjectionFault({
    phase: "process",
    reason: new UnsupportedComposition({
      message: `The rows of ${id} have no open memory owner transaction on this fiber. Write them inside the storage owner's transaction.`,
    }),
  });

const page = (
  keys: ReadonlyArray<string>,
  rows: ReadonlyMap<string, Row>,
  options: ListOptions,
) => {
  const first = options.after === undefined ? 0 : upperBound(keys, options.after);

  const selected = keys.slice(
    first,
    options.limit === undefined ? undefined : first + options.limit,
  );

  return Arr.map(selected, (row_key) => ({ row_key, value: rows.get(row_key)!.value }));
};

/**
 * Rows in the heap of one memory owner. A unit writes to a private write set that
 * commits with the owner's transaction and is dropped on rollback, so a read outside
 * the unit sees committed rows only. A read inside the transaction but on a forked
 * fiber cannot enlist either, so it also sees committed rows only.
 */
const makeStore = (
  // oxlint-disable-next-line anti-slop/no-object-parameters -- The owner is the opaque core transaction identity.
  owner: object,
): Store & {
  readonly [MemoryRows]: (id: string) => {
    readonly head: Head | undefined;
    readonly rows: ReadonlyArray<{ readonly collection: string; readonly key: string } & Row>;
  };
} => {
  const committed = new Map<string, Committed>();
  /** Sorted keys of committed rows, by stream and collection, dropped when a commit changes them. */
  const sorted = new Map<string, Map<string, ReadonlyArray<string>>>();
  /** The open unit's writes. The owner runs one transaction at a time. */
  let written: Map<string, Written> | undefined;

  const participant = {
    onCommit: () => {
      const writes = written;
      written = undefined;

      if (writes === undefined) return;

      for (const [id, write] of writes) {
        const base = committed.get(id) ?? { head: undefined, rows: new Map() };
        const keys = sorted.get(id);

        if (write.cleared) {
          base.rows.clear();
          sorted.delete(id);
        }

        for (const [collection, pending] of write.rows) {
          let rows = base.rows.get(collection);

          for (const [key, row] of pending) {
            if (row === tombstone) {
              if (rows?.delete(key) === true) keys?.delete(collection);
            } else {
              if (rows === undefined) {
                rows = new Map();
                base.rows.set(collection, rows);
              }

              if (!rows.has(key)) keys?.delete(collection);
              rows.set(key, row);
            }
          }

          if (rows?.size === 0) base.rows.delete(collection);
        }

        if (write.head === null) base.head = undefined;
        else if (write.head !== undefined) base.head = write.head;

        if (base.head === undefined && base.rows.size === 0) {
          committed.delete(id);
          sorted.delete(id);
        } else committed.set(id, base);
      }
    },
    onRollback: () => {
      written = undefined;
    },
  };

  /** True on the owner fiber inside its transaction, which then commits or drops `written`. */
  const inUnit = Effect.match(enlist(owner, participant), {
    onFailure: () => false,
    onSuccess: () => true,
  });

  const writeSet = (id: string) =>
    Effect.flatMap(inUnit, (enlisted) => {
      if (!enlisted) return Effect.fail(unwritable(id));

      written ??= new Map();
      let write = written.get(id);

      if (write === undefined) {
        write = { cleared: false, head: undefined, rows: new Map() };
        written.set(id, write);
      }

      return Effect.succeed(write);
    });

  /** Run `body` on the stream's write set. A store write without a unit is a defect. */
  const write = (id: string, body: (write: Written) => void) =>
    Effect.asVoid(
      Effect.map(Effect.orDie(writeSet(id)), (state) => {
        body(state);
      }),
    );

  const pendingRows = (state: Written, collection: string) => {
    let rows = state.rows.get(collection);

    if (rows === undefined) {
      rows = new Map();
      state.rows.set(collection, rows);
    }

    return rows;
  };

  /** The write set of `id` that this fiber sees, if any. */
  const visible = (id: string) =>
    Effect.map(inUnit, (enlisted) =>
      enlisted && written !== undefined ? written.get(id) : undefined,
    );

  const committedRow = (id: string, collection: string, key: string) =>
    committed.get(id)?.rows.get(collection)?.get(key);

  const rowOf = (state: Written | undefined, id: string, collection: string, key: string) => {
    const pending = state?.rows.get(collection)?.get(key);

    if (pending === tombstone) return undefined;

    if (pending !== undefined) return pending;

    if (state?.cleared === true) return undefined;

    return committedRow(id, collection, key);
  };

  /** Every row of `collection` that `state` leaves, by key. */
  const rowsOf = (state: Written | undefined, id: string, collection: string) => {
    const rows = new Map<string, Row>(
      state?.cleared === true ? [] : (committed.get(id)?.rows.get(collection) ?? []),
    );

    for (const [key, row] of state?.rows.get(collection) ?? []) {
      if (row === tombstone) rows.delete(key);
      else rows.set(key, row);
    }

    return rows;
  };

  const committedKeys = (id: string, collection: string) => {
    let streams = sorted.get(id);
    const cached = streams?.get(collection);

    if (cached !== undefined) return cached;

    const keys = Arr.sort(committed.get(id)?.rows.get(collection)?.keys() ?? [], byCodePoint);

    if (streams === undefined) {
      streams = new Map();
      sorted.set(id, streams);
    }

    streams.set(collection, keys);

    return keys;
  };

  return {
    writer: (id) => Effect.asVoid(writeSet(id)),
    head: (id) =>
      Effect.map(visible(id), (state) => {
        if (state?.head === null) return Option.none();

        if (state?.head !== undefined) return Option.some(state.head);

        return Option.fromUndefinedOr(committed.get(id)?.head);
      }),
    saveHead: (id, head) =>
      write(id, (state) => {
        state.head = { ...head };
      }),
    deleteHead: (id) =>
      write(id, (state) => {
        state.head = null;
      }),
    clearRows: (id) =>
      write(id, (state) => {
        state.cleared = true;
        state.rows.clear();
      }),
    deleteBefore: (id, epoch) =>
      write(id, (state) => {
        const collections = new Set([
          ...(state.cleared ? [] : (committed.get(id)?.rows.keys() ?? [])),
          ...state.rows.keys(),
        ]);

        for (const collection of collections) {
          const pending = pendingRows(state, collection);

          for (const [key, row] of rowsOf(state, id, collection))
            if (row.epoch < epoch) pending.set(key, tombstone);
        }
      }),
    upsertRow: (id, row, epoch) =>
      write(id, (state) => {
        pendingRows(state, row.collection).set(row.key, { value: row.value, epoch });
      }),
    deleteRow: (id, collection, key) =>
      write(id, (state) => {
        pendingRows(state, collection).set(key, tombstone);
      }),
    value: (id, collection, key) =>
      Effect.map(visible(id), (state) =>
        Option.map(Option.fromUndefinedOr(rowOf(state, id, collection, key)), (row) => row.value),
      ),
    values: (id, collection, keys) =>
      Effect.map(visible(id), (state) => {
        const values = new Map<string, string>();

        for (const key of keys) {
          const row = rowOf(state, id, collection, key);

          if (row !== undefined) values.set(key, row.value);
        }

        return values;
      }),
    list: (id, collection, options) =>
      Effect.map(visible(id), (state) => {
        if (state === undefined || (!state.cleared && !state.rows.has(collection))) {
          const rows = committed.get(id)?.rows.get(collection);

          return rows === undefined ? [] : page(committedKeys(id, collection), rows, options);
        }

        const rows = rowsOf(state, id, collection);

        return page(Arr.sort(rows.keys(), byCodePoint), rows, options);
      }),
    // The heap stores every string, like SQLite.
    unstorable: () => Option.none(),
    [MemoryRows]: (id) => ({
      head: committed.get(id)?.head,
      rows: Arr.flatMap(Arr.fromIterable(committed.get(id)?.rows ?? []), ([collection, rows]) =>
        Arr.map(Arr.fromIterable(rows), ([key, row]) => ({ collection, key, ...row })),
      ),
    }),
  };
};

const stores = new WeakMap<object, Store>();

/** The one store of `owner`, so that every layer built over the owner shares its rows. */
export const memoryStore = (
  // oxlint-disable-next-line anti-slop/no-object-parameters -- The owner is the opaque core transaction identity.
  owner: object,
) => {
  let store = stores.get(owner);

  if (store === undefined) {
    store = makeStore(owner);
    stores.set(owner, store);
  }

  return store;
};
