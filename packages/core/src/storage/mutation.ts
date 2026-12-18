import { Data, Schema } from "effect";
import {
  StreamId,
  StreamsyOffset,
  ProducerId,
  StreamRecord,
  StoredMessage,
  ProducerState,
  RecordPatch,
} from "../schema/index.ts";

export const ProducerPrecondition = Schema.Struct({
  producerId: ProducerId,
  expected: Schema.Option(ProducerState), // None = insert only if absent
  next: ProducerState,
});

/** One message of the head that a `ReplacePrefix` stores. */
export const HeadMessage = Schema.Union([
  /** Copy the stored message at this offset, which is at or below `through`, byte for byte. */
  Schema.TaggedStruct("Copy", { offset: StreamsyOffset }),
  Schema.TaggedStruct("Write", { data: Schema.Uint8Array }),
]);

export const Operation = Schema.Union([
  Schema.TaggedStruct("Create", {
    record: StreamRecord,
    initialMessages: Schema.Array(StoredMessage),
    forkSource: Schema.optionalKey(Schema.Struct({ id: StreamId, liveAtOffset: StreamsyOffset })),
  }),
  Schema.TaggedStruct("Append", {
    streamId: StreamId,
    messages: Schema.Array(StoredMessage),
    patch: RecordPatch,
    expectedOffset: Schema.optionalKey(StreamsyOffset),
    expectedClosed: Schema.optionalKey(Schema.Boolean),
    producer: Schema.optionalKey(ProducerPrecondition),
  }),
  Schema.TaggedStruct("Delete", {
    streamId: StreamId,
    reason: Schema.Literals(["delete", "expiry"]),
    expectedExpiresAtMs: Schema.optionalKey(Schema.Finite),
  }),
  /**
   * Remove every message at or below `through` and store `head` in their place. Message `k` of
   * `n` goes to sub-offset `k` of the sequence before `through`, and the last one to `through`.
   * Each gets the append time of the message that was at `through`. Of the stream record, only
   * `horizon` changes: storage sets it to the trim point of `through`, the offset of message 1
   * of the head, whatever the size of the head (`REF-sg4su2`, `REF-v94fdp`). So every replace
   * that removes messages moves `horizon` strictly forward.
   *
   * The operation applies with `removed: 0` and writes nothing when the `horizon` of the record
   * already covers `through`, or when the stream has no `horizon` and no message at or below
   * `through`, as at the zero offset.
   */
  Schema.TaggedStruct("ReplacePrefix", {
    streamId: StreamId,
    through: StreamsyOffset,
    /** `createdAt` of the stream that the head was planned from. */
    expectedCreatedAt: Schema.Finite,
    /**
     * `horizon` of the stream record, read before the head was planned. Absent means that the
     * record had none. Every replace that removes a message moves it, so it shows that the
     * planned messages are still there. It is checked only when there is something to remove.
     */
    expectedHorizon: Schema.optionalKey(StreamsyOffset),
    head: Schema.Array(HeadMessage),
  }),
]);

export const Mutation = Schema.Struct({ operations: Schema.NonEmptyArray(Operation) });

export const OperationResult = Schema.Union([
  Schema.TaggedStruct("Created", { record: StreamRecord }),
  Schema.TaggedStruct("Appended", { record: StreamRecord }),
  Schema.TaggedStruct("Purged", { record: StreamRecord }),
  Schema.TaggedStruct("SoftDeleted", { record: StreamRecord }),
  Schema.TaggedStruct("PrefixReplaced", { record: StreamRecord, removed: Schema.Finite }),
]);

/** The success channel of a storage mutation contains only applied operation results. */
export const MutationApplied = Schema.TaggedStruct("Applied", {
  results: Schema.NonEmptyArray(OperationResult),
});

export class MutationRejected extends Schema.TaggedError<MutationRejected>()("MutationRejected", {
  index: Schema.Finite,
  reason: Schema.Literals([
    "offset",
    "closed",
    "producer",
    "exists",
    "not-found",
    "gone",
    "fork-source-gone",
    "expiry-mismatch",
    /** `ReplacePrefix`: no message is at `through`. */
    "unknown-offset",
    /** `ReplacePrefix` on a fork or a fork source, or a fork of a trimmed or compacted stream. */
    "forked",
    /** `ReplacePrefix`: another `createdAt` or horizon, or a message to copy is missing. */
    "changed",
  ]),
  record: Schema.Option(StreamRecord),
}) {}

export type ProducerPrecondition = typeof ProducerPrecondition.Type;

export type HeadMessage = typeof HeadMessage.Type;

export type Operation = typeof Operation.Type;

export type Mutation = typeof Mutation.Type;

export type OperationResult = typeof OperationResult.Type;

export type MutationApplied = typeof MutationApplied.Type;

/**
 * Constructors and matchers for the storage values above. They build plain
 * objects and do not validate; storage decodes at its own boundary.
 */
export const Operations = Data.taggedEnum<Operation>();

export const HeadMessages = Data.taggedEnum<HeadMessage>();

export const OperationResults = Data.taggedEnum<OperationResult>();

export const Mutations = Data.taggedEnum<MutationApplied>();
