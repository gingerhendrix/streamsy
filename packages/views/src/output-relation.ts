import { Array, Order } from "effect";
import type { JsonObject } from "./ir/contracts.ts";
import { compareRowKeys } from "./runtime/key.ts";

const snapshotKeyOrder = Order.make<string>((left, right) => {
  const order = compareRowKeys(left, right);

  return order < 0 ? -1 : order > 0 ? 1 : 0;
});

export class OutputRelation {
  private readonly rows = new Map<string, JsonObject>();
  private cached: ReadonlyArray<JsonObject> | undefined = Object.freeze([]);

  set(key: string, row: JsonObject | undefined) {
    if (row === undefined) {
      if (!this.rows.delete(key)) return;
    } else this.rows.set(key, row);

    this.cached = undefined;
  }

  clear() {
    this.rows.clear();
    this.cached = Object.freeze([]);
  }

  get array() {
    return (this.cached ??= Object.freeze(
      Array.map(Array.sort([...this.rows.keys()], snapshotKeyOrder), (key) => this.rows.get(key)!),
    ));
  }
}
