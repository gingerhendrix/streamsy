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
 * Whether the stream whose oldest message is at `oldest` begins with a head of two or more
 * messages, such as a stored snapshot. An append always gives sub-offset 0, and such a head
 * starts at sub-offset 1.
 */
export const startsWithHead = (oldest: StreamsyOffset): boolean => parseSub(oldest) > 0n;

/**
 * Whether `offset` is the last message of the head at `oldest`. That message took the offset of
 * an appended one, so a plan made before the head can name this offset and mean another message.
 * A State plan never copies the end of a head, because it is a `snapshot-end`.
 */
export const isHeadEnd = (oldest: StreamsyOffset, offset: StreamsyOffset): boolean =>
  startsWithHead(oldest) && offset === next(oldest);

/**
 * Whether replacing the messages at or below `through` has nothing to remove: there is no
 * message there, or the head of an earlier replace already covers `through`.
 */
export const isPrefixReplaced = (
  oldest: StreamsyOffset | undefined,
  through: StreamsyOffset,
): boolean =>
  oldest === undefined || through < oldest || (startsWithHead(oldest) && through <= next(oldest));
