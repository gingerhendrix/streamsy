import type { LocalOutputChange } from "@streamsy/views";
import { Array, Record } from "effect";
import { compareRowKeys, encodeRowKey } from "./row-key.ts";

type Row = NonNullable<LocalOutputChange["value"]>;

class OutputRows {
  private keys: string[] = [];
  private rows: Row[] = [];
  private published: ReadonlyArray<Row> = [];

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

  update(changes: ReadonlyMap<string, Row | undefined>) {
    const edits = [...changes];

    if (edits.length === 1) {
      const [key, row] = edits[0]!;
      const at = this.find(key);
      const present = this.keys[at] === key;

      if (row !== undefined) {
        if (!present) this.keys.splice(at, 0, key);
        this.rows.splice(at, present ? 1 : 0, row);
      } else if (present) {
        this.keys.splice(at, 1);
        this.rows.splice(at, 1);
      }

      return;
    }

    // Merge larger batches in one pass so seed and reset do not shift the same rows repeatedly.
    edits.sort(([left], [right]) => compareRowKeys(left, right));
    const keys: string[] = [];
    const rows: Row[] = [];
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
  }

  /**
   * Publish a copy after an update. The copy is not frozen: freezing a large array costs
   * milliseconds, the readonly type forbids writes, and later updates never touch it.
   */
  snapshot(changed: boolean) {
    if (changed) this.published = this.rows.slice();

    return this.published;
  }
}

export const outputRows = (
  names: ReadonlyArray<string>,
): ((delta: ReadonlyArray<LocalOutputChange>) => Readonly<Record<string, ReadonlyArray<Row>>>) => {
  const outputs = Record.fromEntries(Array.map(names, (name) => [name, new OutputRows()] as const));

  return (delta: ReadonlyArray<LocalOutputChange>) => {
    const edits = new Map<string, Map<string, Row | undefined>>();

    for (const change of delta) {
      const view = edits.get(change.view) ?? new Map<string, Row | undefined>();

      view.set(encodeRowKey(change.key), change.value);
      edits.set(change.view, view);
    }

    for (const [view, changes] of edits) outputs[view]!.update(changes);

    // Views that the delta did not touch keep their previous published array.
    return Object.freeze(Record.map(outputs, (output, view) => output.snapshot(edits.has(view))));
  };
};
