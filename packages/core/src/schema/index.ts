import { Schema } from "effect";

export const StreamId = Schema.String.pipe(Schema.brand("StreamId"));

/**
 * A position in a stream, as any Durable Streams server issues it. Offsets are opaque: compare
 * them, but do not parse them. The read sentinels `-1` and `now` are not offsets.
 */
export const Offset = Schema.String.pipe(
  Schema.check(
    Schema.isNonEmpty({ expected: "a non-empty offset" }),
    Schema.makeFilter((value: string) => value !== "-1" && value !== "now", {
      expected: "an offset, not the sentinel -1 or now",
    }),
  ),
  Schema.brand("Offset"),
);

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
