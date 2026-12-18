import { Schema } from "effect";
import { Offset, StreamsyOffset } from "../schema/index.ts";

export const ZERO_OFFSET = StreamsyOffset.make(`${"0".repeat(16)}_${"0".repeat(16)}`);

/** Whether `offset` is an opaque `Offset`: non-empty and not the read sentinels `-1` or `now`. */
export const isValid: (offset: string) => offset is Offset = Offset.is;

/** Whether `offset` has the format that Streamsy storage issues. Servers check this. */
export const isStreamsyOffset: (offset: string) => offset is StreamsyOffset =
  Schema.is(StreamsyOffset);

/** Lexicographic order. The Durable Streams protocol guarantees it for offsets of one stream. */
export const compare = Offset.compare;

const parse = (offset: StreamsyOffset): bigint => BigInt(offset.slice(0, 16));

const parseSub = (offset: StreamsyOffset): bigint => BigInt(offset.slice(17));

const format = (sequence: bigint, sub: bigint): StreamsyOffset =>
  StreamsyOffset.make(`${String(sequence).padStart(16, "0")}_${String(sub).padStart(16, "0")}`);

/** Fixed-width successor; bigint preserves all sixteen decimal digits. */
export function next(previous: StreamsyOffset): StreamsyOffset {
  const value = parse(previous) + 1n;

  if (value > 9999999999999999n) throw new RangeError("Offset exhausted");

  return format(value, 0n);
}

/**
 * The offset of message `k` of the head that replaces the messages at or below `through`. The
 * last message of the head sits at `through` itself. `k` starts at 1. With `k` 0 it is the
 * offset just before the head. `through` must be the offset of an appended message.
 */
export const headOffset = (through: StreamsyOffset, k: number): StreamsyOffset =>
  format(parse(through) - 1n, BigInt(k));

/** The greatest offset below `offset`, so that a read after it starts at `offset`. */
export const before = (offset: StreamsyOffset): StreamsyOffset =>
  parseSub(offset) > 0n
    ? format(parse(offset), parseSub(offset) - 1n)
    : parse(offset) > 0n
      ? format(parse(offset) - 1n, 9999999999999999n)
      : offset;

/**
 * The trim point that a trim or compact at `through` sets, whatever the size of its head: the
 * offset of the first message of the head. A reader part way through the head is above it, and
 * every cursor below `through` that is not in the head is below it (`REF-v94fdp`). `through` must
 * be the offset of an appended message, so it is above the zero offset.
 */
export const trimPoint = (through: StreamsyOffset): StreamsyOffset => headOffset(through, 1);

/** The `through` of the trim or compact that left the trim point `horizon`. */
export const trimmedThrough = (horizon: StreamsyOffset): StreamsyOffset => next(horizon);

/**
 * Whether a trim or compact at `through` has nothing to remove because an earlier one, which
 * left the trim point `horizon`, already covers it. Every trim and compact sets the trim point
 * (`REF-sg4su2`), so a stream without one was never trimmed or compacted.
 */
export const isReplacedThrough = (
  horizon: StreamsyOffset | undefined,
  through: StreamsyOffset,
): boolean => horizon !== undefined && through <= trimmedThrough(horizon);
