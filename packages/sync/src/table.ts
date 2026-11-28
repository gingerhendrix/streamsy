import { StreamAddress } from "@streamsy/core";
import { Record } from "effect";
import type { LocalInputChange } from "@streamsy/views";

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

export type SeedRow = Extract<LocalInputChange, { readonly kind: "upsert" }>;

export type Row = SeedRow["value"];

export type StateItem = StreamAddress.StateEvent<Row>;

export const collectionKey = (type: string, key: string) => `${type}\u0000${key}`;

/** The confirmed rows of one State stream at its applied offset. */
export class Table {
  readonly #rows = new Map<string, Map<string, Row>>();
  #offset = "-1";
  #snapshot: Set<string> | undefined;

  constructor(
    readonly state: {
      readonly key: string;
      readonly collections: StreamAddress.Collections;
    },
  ) {
    for (const type of Record.keys(state.collections)) this.#rows.set(type, new Map());
  }

  get offset(): string {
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

  apply(items: Iterable<StateItem>, nextOffset: string): Applied {
    const changed = new Map<string, KeyChange>();
    let cleared = false;

    for (const item of items) {
      if (StreamAddress.isControl(item)) {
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

      if (StreamAddress.isUpsert(item)) {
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
