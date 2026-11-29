import { Array, Option, Schema } from "effect";
import type { Store } from "./state-table-store.ts";

/** Decode one stored value, which is canonical JSON, with its collection schema. */
export const decodeRow = <A, I, RD, RE>(schema: Schema.Codec<A, I, RD, RE>, json: string) =>
  Schema.decodeEffect(Schema.fromJsonString(Schema.toCodecJson(schema)))(json);

/** Encode one row to the canonical JSON that the table stores for it. */
export const encodeRow = <A, I, RD, RE>(schema: Schema.Codec<A, I, RD, RE>, value: A) =>
  Schema.encodeEffect(Schema.fromJsonString(Schema.toCodecJson(schema)))(value);

/**
 * The stored JSON of each key that has a row. A missing key has no entry, and nor has a
 * key that the table cannot store.
 */
export const storedValues = (
  store: Store,
  id: string,
  collection: string,
  keys: ReadonlyArray<string>,
) =>
  store.values(
    id,
    collection,
    Array.filter(keys, (key) => Option.isNone(store.unstorable(collection, key))),
  );
