import { Schema } from "effect";

export const StreamId = Schema.String.pipe(Schema.brand("StreamId"));

const OffsetSchema = Schema.String.pipe(
  Schema.check(
    Schema.isNonEmpty({ expected: "a non-empty offset" }),
    Schema.makeFilter((value: string) => value !== "-1" && value !== "now", {
      expected: "an offset, not the sentinel -1 or now",
    }),
  ),
  Schema.brand("Offset"),
);

/**
 * A position in a stream, as any Durable Streams server issues it. Offsets are opaque: compare
 * them, but do not parse them. The read sentinels `-1` and `now` are not offsets.
 *
 * `Offset` is a schema, and it has two helpers:
 *
 * - `Offset.compare(a, b)` orders two offsets of one stream. It returns a negative number, `0`
 *   or a positive number. The Durable Streams protocol guarantees lexicographic order for the
 *   offsets of one stream.
 * - `Offset.is(value)` is `true` for a non-empty string that is not `-1` or `now`.
 */
export const Offset: typeof OffsetSchema & {
  readonly compare: (a: string, b: string) => number;
  readonly is: (value: unknown) => value is typeof OffsetSchema.Type;
} = Object.assign(OffsetSchema, {
  compare: (a: string, b: string): number => (a === b ? 0 : a < b ? -1 : 1),
  is: Schema.is(OffsetSchema),
});

/**
 * An offset that a reader can start from: an opaque `Offset`, or `"-1"` before the first
 * read. Projections keep one for each input, and sync replicas one for each stream. Compare
 * two real offsets of one stream with `Offset.compare`. Do not parse them.
 */
export const InputOffset = Schema.Union([Schema.Literal("-1"), Offset]);

/** The offset format that Streamsy storage issues. Every `StreamsyOffset` is an `Offset`. */
export const StreamsyOffset = Offset.pipe(
  Schema.check(Schema.isPattern(/^\d{16}_\d{16}$/)),
  Schema.brand("StreamsyOffset"),
);

export const ProducerId = Schema.String.pipe(Schema.brand("ProducerId"));

export const StreamConfig = Schema.Struct({
  contentType: Schema.String,
  ttlSeconds: Schema.optionalKey(Schema.Finite),
  expiresAt: Schema.optionalKey(Schema.String),
  createdAt: Schema.Finite,
});

export const StreamLifecycle = Schema.Struct({
  lastSeq: Schema.optionalKey(Schema.String),
  closed: Schema.Boolean,
  closedAt: Schema.optionalKey(Schema.Finite),
  forkedFrom: Schema.optionalKey(StreamId),
  forkOffset: Schema.optionalKey(StreamsyOffset),
  forkSubOffset: Schema.optionalKey(Schema.Finite),
  softDeleted: Schema.Boolean,
  expiresAtMs: Schema.optionalKey(Schema.Finite),
});

export const StreamRecord = Schema.Struct({
  id: StreamId,
  config: StreamConfig,
  lifecycle: StreamLifecycle,
  currentOffset: StreamsyOffset,
  /**
   * The trim point: the lowest cursor that can still be read after a trim or a compact, the
   * first offset of the head that it stored. Absent when the stream was never trimmed or
   * compacted. Only `ReplacePrefix` sets it, and each one moves it forward.
   */
  horizon: Schema.optionalKey(StreamsyOffset),
});

export const StoredMessage = Schema.Struct({
  offset: StreamsyOffset,
  timestamp: Schema.Finite,
  data: Schema.Uint8Array,
});

export const ProducerState = Schema.Struct({ epoch: Schema.Finite, lastSeq: Schema.Finite });

export const MessageWindow = Schema.Struct({
  after: Schema.optionalKey(StreamsyOffset),
  until: Schema.optionalKey(StreamsyOffset),
  limit: Schema.optionalKey(Schema.Finite),
});

export const ChangeSnapshot = Schema.Struct({
  present: Schema.Boolean,
  currentOffset: StreamsyOffset,
  closed: Schema.Boolean,
  softDeleted: Schema.Boolean,
});

export type StreamId = typeof StreamId.Type;

export type Offset = typeof Offset.Type;

export type InputOffset = typeof InputOffset.Type;

export type StreamsyOffset = typeof StreamsyOffset.Type;

export type ProducerId = typeof ProducerId.Type;

export interface StreamConfig extends Schema.Schema.Type<typeof StreamConfig> {}

export interface StreamLifecycle extends Schema.Schema.Type<typeof StreamLifecycle> {}

export interface StreamRecord extends Schema.Schema.Type<typeof StreamRecord> {}

export interface StoredMessage extends Schema.Schema.Type<typeof StoredMessage> {}

export interface ProducerState extends Schema.Schema.Type<typeof ProducerState> {}

export interface MessageWindow extends Schema.Schema.Type<typeof MessageWindow> {}

export interface ChangeSnapshot extends Schema.Schema.Type<typeof ChangeSnapshot> {}

export const RecordPatch = Schema.Struct({
  currentOffset: Schema.optionalKey(StreamsyOffset),
  config: Schema.optionalKey(
    Schema.Struct({
      ttlSeconds: Schema.optionalKey(Schema.Finite),
      expiresAt: Schema.optionalKey(Schema.String),
    }),
  ),
  lifecycle: Schema.optionalKey(
    Schema.Struct({
      ...StreamLifecycle.fields,
      closed: Schema.optionalKey(Schema.Boolean),
      softDeleted: Schema.optionalKey(Schema.Boolean),
    }),
  ),
  clear: Schema.optionalKey(
    Schema.Array(Schema.Literals(["ttlSeconds", "expiresAt", "expiresAtMs", "lastSeq"])),
  ),
});

export interface RecordPatch extends Schema.Schema.Type<typeof RecordPatch> {}
