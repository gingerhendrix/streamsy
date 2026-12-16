import type { Input } from "@streamsy/views";
import {
  Equal,
  Predicate,
  Record,
  type Cause,
  type Duration,
  type Effect,
  type Fiber,
} from "effect";
import type { Confirmation } from "./confirm.ts";
import type { MutateError } from "./errors.ts";
import type { CollectionTx, Tx } from "./mutation.ts";
import type { Replica, Writes, Write } from "./replica.ts";
import type { PendingStatus } from "./status.ts";
import { collectionKey, type KeyChange, type Row } from "./table.ts";
import type { LocalInputChange } from "@streamsy/views";

export interface Pending {
  readonly txid: string;
  readonly mutation: string;
  optimistic: (tx: Tx) => void;
  readonly started: number;
  epoch: number;
  readonly settle: Effect.Effect<void>;
  readonly fail: (failure: Cause.Cause<MutateError>) => Effect.Effect<void>;
  readonly shutdown: Effect.Effect<void>;
  readonly dropped: Set<string>;
  state: PendingStatus["state"];
  /** Epoch milliseconds of the answer. */
  sentAt: number | undefined;
  /** The time a confirmation may take after the answer, counted while the replicas are online. */
  readonly confirmTimeout: Duration.Duration;
  /** The deadline's timer, from the answer until the deadline or the transaction ends. */
  timer: Fiber.Fiber<void> | undefined;
  /** The deadline passed while a held replica was offline. A new one starts when it is back. */
  overdue: boolean;
  confirmations: ReadonlyArray<Confirmation> | undefined;
  /** The indexes of the confirmations that one or more of the transaction's replicas reached. */
  readonly reached: Set<number>;
  writes: Map<string, Writes>;
  reads: Set<string>;
  /**
   * The replicas that any run read or wrote. `reads` covers the last run only, so it loses a
   * written replica once the segment there drops.
   */
  readonly touched: Set<string>;
  /** An `update` named a missing row in the last replay. */
  skipped: boolean;
  /** The value that `optimistic` threw in the last replay. */
  thrown: { readonly cause: unknown } | undefined;
  /** A replay threw and the engine logged it. It logs once for each transaction. */
  reported: boolean;
}

/** A State key: a non-empty string, or a finite number that the engine stores as a string. */
const isKey = (key: Row[string] | undefined): key is string | number =>
  (Predicate.isString(key) && key !== "") || (Predicate.isNumber(key) && Number.isFinite(key));

type LocateReplica = (state: Input, params: Readonly<Record<string, unknown>>) => Replica;

/** Replay one mutation over the table and the preceding transactions in log order. */
export function replay(tx: Pending, layers: ReadonlyArray<Pending>, locate: LocateReplica) {
  const own = new Map<string, Writes>();
  const reads = new Set<string>();

  let skipped = false;

  const below = (replica: Replica, type: string, key: string): Row | undefined => {
    const id = collectionKey(type, key);
    const mine = own.get(replica.id)?.get(id);

    if (mine !== undefined) return mine.row;

    for (let i = layers.length - 1; i >= 0; i--) {
      const write = layers[i]?.writes.get(replica.id)?.get(id);

      if (write !== undefined) return write.row;
    }

    return replica.table.get(type, key);
  };

  const write = (replica: Replica, type: string, key: string, row: Row | undefined) => {
    if (tx.dropped.has(replica.id)) return;

    const writes = own.get(replica.id) ?? new Map<string, Write>();
    writes.set(collectionKey(type, key), { type, key, row });
    own.set(replica.id, writes);
  };

  const handle = (replica: Replica, type: string, field: string): CollectionTx<Row> => ({
    get: (key) => {
      reads.add(replica.id);

      return below(replica, type, key);
    },
    getMany: (keys) => {
      reads.add(replica.id);

      const found = new Map<string, Row>();

      for (const key of keys) {
        const row = below(replica, type, key);

        if (row !== undefined) found.set(key, row);
      }

      return found;
    },
    list: () => {
      reads.add(replica.id);

      const rows = new Map(replica.table.entries(type));

      const apply = (writes: Writes | undefined) => {
        for (const row of writes?.values() ?? []) {
          if (row.type !== type) continue;

          if (row.row === undefined) rows.delete(row.key);
          else rows.set(row.key, row.row);
        }
      };

      for (const layer of layers) apply(layer.writes.get(replica.id));

      apply(own.get(replica.id));

      return [...rows.values()];
    },
    upsert: (row) => {
      const key = row[field];

      if (!isKey(key)) throw new TypeError(`Invalid state key for collection "${type}"`);

      write(replica, type, String(key), row);
    },
    update: (key, patch) => {
      // A patch may repeat the row's key, but it cannot move the row to another key.
      if (Record.has(patch, field)) {
        const value = patch[field];

        if (!isKey(value) || String(value) !== key)
          throw new TypeError(`An update cannot change the key field "${field}" of "${type}"`);
      }

      reads.add(replica.id);
      const row = below(replica, type, key);

      if (row === undefined) skipped = true;
      else {
        const next = { ...row };

        // `undefined` has no JSON form, so a patch field set to `undefined` removes the field.
        for (const [name, value] of Record.toEntries(patch)) {
          if (value === undefined) delete next[name];
          else next[name] = value;
        }

        write(replica, type, key, next);
      }
    },
    delete: (key) => write(replica, type, key, undefined),
  });

  const at: Tx["at"] = (state, ...[params]) => {
    // A singleton State stream takes no params; its route reads none.
    const replica = locate(state, params ?? {});

    const handles = Record.map(state.collections, (definition, type) =>
      handle(replica, type, String(definition.key)),
    );

    // SAFETY: each handle operates on only the declared collection and its key.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The engine stores the JSON rows of all collections uniformly.
    return handles as ReturnType<Tx["at"]>;
  };

  let thrown: Pending["thrown"];

  // A throwing optimistic function contributes no writes. The engine reports what it threw: on
  // the first run it fails the mutation, and on a replay it logs it once.
  try {
    tx.optimistic({ at });
  } catch (cause) {
    own.clear();
    thrown = { cause };
  }

  for (const id of own.keys()) reads.add(id);

  for (const id of reads) tx.touched.add(id);

  tx.writes = own;
  tx.reads = reads;
  tx.skipped = skipped;
  tx.thrown = thrown;
}

/**
 * Drop the optimistic writes of a transaction on every replica, for good. It then holds no
 * segment, so it settles with its answer and waits for no confirmation.
 */
export function discard(tx: Pending) {
  tx.optimistic = () => {};

  tx.writes = new Map();
  tx.reads = new Set();
  tx.touched.clear();
}

// Rows are JSON values, so a structural comparison ignores key order.
const same = (a: Row | undefined, b: Row | undefined) => a === b || Equal.equals(a, b);

/** Rebuild the overlay and emit only rows whose visible value changed. */
export function difference(
  replica: Replica,
  pending: ReadonlyArray<Pending>,
  server: ReadonlyMap<string, KeyChange>,
  cleared: boolean,
) {
  const next: Writes = new Map();

  for (const tx of pending)
    for (const [id, write] of tx.writes.get(replica.id) ?? [])
      if (!tx.dropped.has(replica.id)) next.set(id, write);

  const touched = new Map(server);

  if (cleared) for (const [id, write] of replica.visible) touched.set(id, write);

  for (const [id, write] of replica.overlay) touched.set(id, write);

  for (const [id, write] of next) touched.set(id, write);

  replica.overlay = next;

  const changes: LocalInputChange[] = [];
  const state = replica.source.state.key;

  let forwarded = 0;
  let compensating = 0;

  for (const [id, { type, key }] of touched) {
    const optimistic = next.get(id);
    const row = optimistic === undefined ? replica.table.get(type, key) : optimistic.row;

    if (same(replica.visible.get(id)?.row, row)) continue;

    if (row === undefined) {
      replica.visible.delete(id);
      changes.push({ state, collection: type, key, kind: "delete" });
    } else {
      replica.visible.set(id, { type, key, row });
      changes.push({ state, collection: type, key, kind: "upsert", value: row });
    }

    if (server.has(id)) forwarded++;
    else compensating++;
  }

  return { changes, compensating, suppressed: server.size - forwarded };
}
