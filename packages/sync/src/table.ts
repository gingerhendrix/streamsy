import { DurableState, type Offset } from "@streamsy/core";
import { Record } from "effect";
import type { LocalSeedRow } from "@streamsy/views";

export interface KeyChange {
  readonly type: string;
  readonly key: string;
}

export interface Applied {
  /** Keys named by the batch. Rows removed by controls alone are omitted. */
  readonly changes: ReadonlyArray<KeyChange>;
  /** A reset or snapshot end may have removed other rows. */
  readonly cleared: boolean;
}

export type SeedRow = LocalSeedRow;

export type Row = SeedRow["value"];

export type StateItem = DurableState.Event<Row>;

/**
 * The applied offset of one replica: an opaque `Offset` that a reader returned, or `"-1"`
 * before the replica has read its stream. Compare two offsets of one stream with `compare`.
 * Do not parse them.
 */
export type ReplicaOffset = Offset | "-1";

export const collectionKey = (type: string, key: string) => `${type}\u0000${key}`;

/** The confirmed rows of one State stream at its applied offset. */
export class Table {
  readonly #rows = new Map<string, Map<string, Row>>();
  #offset: ReplicaOffset = "-1";
  #snapshot: Set<string> | undefined;

  constructor(
    readonly state: {
      readonly key: string;
      readonly collections: DurableState.Collections;
    },
  ) {
    for (const type of Record.keys(state.collections)) this.#rows.set(type, new Map());
  }

  get offset(): ReplicaOffset {
    return this.#offset;
  }

  get(type: string, key: string): Row | undefined {
    return this.#rows.get(type)?.get(key);
  }

  getMany(type: string, keys: Iterable<string>): Map<string, Row> {
    const found = new Map<string, Row>();
    const rows = this.#rows.get(type);

    for (const key of keys) {
      const row = rows?.get(key);

      if (row !== undefined) found.set(key, row);
    }

    return found;
  }

  /** Enumerate the current rows as keyed seeds for a local view. */
  list(type?: string): ReadonlyArray<SeedRow> {
    const rows: SeedRow[] = [];

    for (const [collection, table] of this.#rows) {
      if (type !== undefined && type !== collection) continue;

      for (const [key, value] of table)
        rows.push({ state: this.state.key, collection, key, kind: "upsert", value });
    }

    return rows;
  }

  entries(type: string): Iterable<readonly [string, Row]> {
    return this.#rows.get(type)?.entries() ?? [];
  }

  apply(items: Iterable<StateItem>, nextOffset: Offset): Applied {
    const changed = new Map<string, KeyChange>();
    let cleared = false;

    for (const item of items) {
      if (DurableState.isControl(item)) {
        const control = item.headers.control;

        if (control === "reset") {
          for (const table of this.#rows.values()) table.clear();
          this.#snapshot = undefined;
          cleared = true;
        } else if (control === "snapshot-start") {
          this.#snapshot = new Set();
        } else if (this.#snapshot !== undefined) {
          for (const [type, table] of this.#rows)
            for (const key of table.keys())
              if (!this.#snapshot.has(collectionKey(type, key))) table.delete(key);

          this.#snapshot = undefined;
          cleared = true;
        }

        continue;
      }

      const { type, key } = item;
      const table = this.#rows.get(type);

      if (table === undefined) continue;
      const id = collectionKey(type, key);

      if (DurableState.isUpsert(item)) {
        table.set(key, item.value);
        this.#snapshot?.add(id);
      } else {
        table.delete(key);
        this.#snapshot?.delete(id);
      }

      changed.set(id, { type, key });
    }

    this.#offset = nextOffset;

    return { changes: [...changed.values()], cleared };
  }
}
