import type { JsonObject } from "./ir/contracts.ts";
import { compareRowKeys } from "./runtime/key.ts";

/**
 * The rows of one output in encoded row-key order, kept in order as edits arrive.
 *
 * `array` returns the current rows without sorting. A returned array never changes: the next
 * edit copies it first. It is not frozen, because freezing a large array costs milliseconds on
 * every commit, and its readonly type already forbids writes.
 */
export class OutputRelation {
  private keys: string[] = [];
  private rows: JsonObject[] = [];
  private shared = false;
  private frozen = false;

  private find(key: string, start = 0) {
    let low = start;
    let high = this.keys.length;

    while (low < high) {
      const middle = low + Math.floor((high - low) / 2);

      if (compareRowKeys(this.keys[middle]!, key) < 0) low = middle + 1;
      else high = middle;
    }

    return low;
  }

  /** Apply keyed edits in one step. `undefined` deletes a row. A later edit to a key wins. */
  update(changes: ReadonlyMap<string, JsonObject | undefined>) {
    if (changes.size === 1) {
      const [key, row] = changes.entries().next().value!;
      const at = this.find(key);
      const present = this.keys[at] === key;

      if (row === undefined && !present) return;

      if (this.shared) {
        this.rows = this.rows.slice();
        this.shared = false;
        this.frozen = false;
      }

      if (row === undefined) {
        this.keys.splice(at, 1);
        this.rows.splice(at, 1);
      } else if (present) this.rows[at] = row;
      else {
        this.keys.splice(at, 0, key);
        this.rows.splice(at, 0, row);
      }

      return;
    }

    if (changes.size === 0) return;

    // Merge a larger batch in one pass, so a seed or a reset does not shift the same rows again.
    const edits = [...changes];
    edits.sort(([left], [right]) => compareRowKeys(left, right));
    const keys: string[] = [];
    const rows: JsonObject[] = [];
    let cursor = 0;

    for (const [key, row] of edits) {
      const at = this.find(key, cursor);

      for (; cursor < at; cursor++) {
        keys.push(this.keys[cursor]!);
        rows.push(this.rows[cursor]!);
      }

      if (this.keys[cursor] === key) cursor++;

      if (row !== undefined) {
        keys.push(key);
        rows.push(row);
      }
    }

    for (; cursor < this.keys.length; cursor++) {
      keys.push(this.keys[cursor]!);
      rows.push(this.rows[cursor]!);
    }

    this.keys = keys;
    this.rows = rows;
    this.shared = false;
    this.frozen = false;
  }

  clear() {
    this.keys = [];
    this.rows = [];
    this.shared = false;
    this.frozen = false;
  }

  get array(): ReadonlyArray<JsonObject> {
    this.shared = true;

    return this.rows;
  }

  /**
   * The same array as `array`, frozen. It is frozen once after each change, because even
   * `Object.isFrozen` walks a large array. `View.live` snapshots publish frozen rows.
   */
  get frozenArray(): ReadonlyArray<JsonObject> {
    const rows = this.array;

    if (!this.frozen) {
      Object.freeze(rows);
      this.frozen = true;
    }

    return rows;
  }
}

/** Group keyed output edits by relation, so each relation applies its edits in one step. */
export const groupEdits = <R>(
  edits: Iterable<{
    readonly relation: R;
    readonly key: string;
    readonly row: JsonObject | undefined;
  }>,
) => {
  const grouped = new Map<R, Map<string, JsonObject | undefined>>();

  for (const { relation, key, row } of edits) {
    const changes = grouped.get(relation) ?? new Map<string, JsonObject | undefined>();
    changes.set(key, row);
    grouped.set(relation, changes);
  }

  return grouped;
};
