import { Schema } from "effect";
import { Offset, StreamsyOffset } from "../schema/index.ts";

export const ZERO_OFFSET = StreamsyOffset.make(`${"0".repeat(16)}_${"0".repeat(16)}`);

/** Whether `offset` is an opaque `Offset`: non-empty and not the read sentinels `-1` or `now`. */
export const isValid: (offset: string) => offset is Offset = Schema.is(Offset);

/** Whether `offset` has the format that Streamsy storage issues. Servers check this. */
export const isStreamsyOffset: (offset: string) => offset is StreamsyOffset =
  Schema.is(StreamsyOffset);

/** Lexicographic order. The Durable Streams protocol guarantees it for offsets of one stream. */
export const compare = (a: string, b: string): number => (a === b ? 0 : a < b ? -1 : 1);

const parse = (offset: StreamsyOffset): bigint => BigInt(offset.slice(0, 16));

/** Fixed-width successor; bigint preserves all sixteen decimal digits. */
export function next(previous: StreamsyOffset): StreamsyOffset {
  const value = parse(previous) + 1n;

  if (value > 9999999999999999n) throw new RangeError("Offset exhausted");

  return StreamsyOffset.make(`${String(value).padStart(16, "0")}_${"0".repeat(16)}`);
}
