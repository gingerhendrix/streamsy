import { InputOffset, Offset } from "@streamsy/core";
import { Array, Option, Order, Record, Schema } from "effect";

/** Length-safe encoding of inert string components; no persistence decoding here. */
export const encodeKey = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));

export const Counter = Schema.Finite.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0));

const terminal = {
  closed: Schema.optionalKey(Schema.Boolean),
  gone: Schema.optionalKey(Schema.Literal(true)),
};

export const Range = Schema.Struct({ from: InputOffset, nextOffset: InputOffset, ...terminal });

export interface Range extends Schema.Schema.Type<typeof Range> {}

/** A range with the item count a retry must reproduce exactly. */
export const PinnedRange = Schema.Struct({
  from: InputOffset,
  nextOffset: InputOffset,
  count: Counter,
  /**
   * The storage offset of the first message, when the reader gave it. A compact that removed a
   * message of the range puts another offset first. Optional, so a pin without it still loads,
   * and a process that does not know it ignores it. It is not part of the unit key.
   */
  firstOffset: Schema.optionalKey(Offset),
  /**
   * The trim point of the stream at the read, when it had one. A custom compact can put another
   * message at the first offset, and then only the trim point has changed. Like `firstOffset`,
   * it is optional and not part of the unit key.
   */
  horizon: Schema.optionalKey(Offset),
  upToDate: Schema.optionalKey(Schema.Boolean),
  ...terminal,
});

export interface PinnedRange extends Schema.Schema.Type<typeof PinnedRange> {}

/**
 * The handler-visible slice of an input with no range in a pinned unit: no items, and the
 * cursor and `upToDate` flag that the first attempt saw. It is not part of the unit key.
 */
export const QuietSlice = Schema.Struct({
  from: InputOffset,
  nextOffset: InputOffset,
  upToDate: Schema.Boolean,
});

export interface QuietSlice extends Schema.Schema.Type<typeof QuietSlice> {}

/** A unit pinned before its handler or append; settled by the next pass. */
export const PendingUnit = Schema.Struct({
  ranges: Schema.Record(Schema.String, PinnedRange),
  /** Recorded wake time, preserved across retries. */
  due: Schema.optionalKey(Counter),
  seqs: Schema.optionalKey(Schema.Record(Schema.String, Counter)),
  /**
   * The quiet inputs of the unit, so a retry shows them as the first attempt did. Optional, so a
   * pin without it still loads, and a process that does not know it ignores it.
   */
  quiet: Schema.optionalKey(Schema.Record(Schema.String, QuietSlice)),
});

export interface PendingUnit extends Schema.Schema.Type<typeof PendingUnit> {}

/** `params` holds the decoded values the declaration was bound with. Keys use the encoded strings. */
export interface Unit<P = Record<string, string>> {
  readonly projectionId: string;
  readonly generation: number;
  readonly params: P;
  /** The inputs that contributed items or a terminal outcome; retries reproduce these. */
  readonly ranges: Record<string, Range>;
  /** Recorded wake time, rather than the clock time when this unit runs. */
  readonly due: Option.Option<number>;
  /** Stable across retries of the same unit. Use it to make a handler's effects idempotent. */
  readonly idempotencyKey: string;
}

/** Deterministic JSON: keys sorted, so equal maps always encode identically. */
export const canonicalParams = (params: Record<string, string>): string =>
  JSON.stringify(
    Record.fromEntries(
      Array.map(Array.sort(Record.keys(params), Order.String), (k) => [k, params[k]]),
    ),
  );

/** The terminal keys of a slice or range. A false or absent key is left out. */
export interface Terminal {
  closed?: true;
  gone?: true;
}

export const terminalOf = (source: {
  readonly closed?: boolean | undefined;
  readonly gone?: boolean | undefined;
}): Terminal => {
  const keys: Terminal = {};

  if (source.closed === true) keys.closed = true;

  if (source.gone === true) keys.gone = true;

  return keys;
};

export const canonicalRanges = (ranges: Record<string, Range>): string =>
  JSON.stringify(
    Record.fromEntries(
      Array.map(Array.sort(Record.keys(ranges), Order.String), (k) => {
        const range = ranges[k];

        return [
          k,
          { from: range?.from, nextOffset: range?.nextOffset, ...terminalOf(range ?? {}) },
        ];
      }),
    ),
  );

/** The key is stable across producer retries; transaction retries may read a longer tail. */
export const unitOf = (
  projectionId: string,
  generation: number,
  params: Record<string, string>,
  ranges: Record<string, Range>,
  due?: number,
): Unit => ({
  projectionId,
  generation,
  params,
  ranges,
  due: Option.fromUndefinedOr(due),
  idempotencyKey: encodeKey([
    projectionId,
    String(generation),
    canonicalParams(params),
    canonicalRanges(ranges),
    ...(due === undefined ? [] : [String(due)]),
  ]),
});

/** The handler view of a kernel unit, with the decoded params. */
export const withParams = <P>(unit: Unit, params: P): Unit<P> => ({ ...unit, params });
