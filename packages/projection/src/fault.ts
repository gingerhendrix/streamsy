import { Match, Predicate, Schema } from "effect";
import {
  DecodeFault,
  EncodeFault,
  InvalidStreamParams,
  StorageFault,
  StreamBusy,
  TransportFault,
  isStreamsFault,
} from "@streamsy/core";

/**
 * A typed handler failure bearing this marker stops its binding without retry. A failure with
 * a boolean `isRetryable` that is `false` stops its binding too, with or without the marker.
 */
export const NonRetryable = Symbol.for("@streamsy/projection/NonRetryable");

/** No live runner for this declaration exists in the selected registry. */
export class NotAttached extends Schema.TaggedError<NotAttached>()("NotAttached", {
  projection: Schema.String,
}) {}

/** Encoded params do not round-trip through the attached declaration's codecs. */
export class InvalidBinding extends Schema.TaggedError<InvalidBinding>()("InvalidBinding", {
  projection: Schema.String,
  params: Schema.Record(Schema.String, Schema.String),
}) {}

const reasonFields = {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
};

/** Another writer saved the record or claimed the output first. A retry reloads the token. */
export class TokenConflict extends Schema.TaggedError<TokenConflict>()(
  "TokenConflict",
  reasonFields,
) {
  get isRetryable(): boolean {
    return true;
  }
}

/** An input does not have the history after its checkpoint offset, or the binding ended after losing one. */
export class HistoryUnavailable extends Schema.TaggedError<HistoryUnavailable>()(
  "HistoryUnavailable",
  { ...reasonFields, stream: Schema.optionalKey(Schema.String) },
) {
  get isRetryable(): boolean {
    return false;
  }
}

/**
 * An input stream does not exist: the store has no record of it, because it was never created or
 * was removed. Create the stream before the first run. A soft-deleted stream, or history missing
 * after the checkpoint offset, is `HistoryUnavailable`. Not retryable: no retry creates the stream.
 */
export class InputNotFound extends Schema.TaggedError<InputNotFound>()("InputNotFound", {
  ...reasonFields,
  stream: Schema.String,
}) {
  get isRetryable(): boolean {
    return false;
  }
}

/** The generation was retired. A newer generation owns the projection. */
export class RetiredGeneration extends Schema.TaggedError<RetiredGeneration>()(
  "RetiredGeneration",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** A pinned range can no longer be read the same way. A new generation fixes it. */
export class RangeUnreproducible extends Schema.TaggedError<RangeUnreproducible>()(
  "RangeUnreproducible",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** The stored identity does not match the deployed declaration. */
export class IdentityMismatch extends Schema.TaggedError<IdentityMismatch>()(
  "IdentityMismatch",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** A wait names a generation other than the attached one. */
export class GenerationMismatch extends Schema.TaggedError<GenerationMismatch>()(
  "GenerationMismatch",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** A newer generation has written. This runner must stop. */
export class SupersededGeneration extends Schema.TaggedError<SupersededGeneration>()(
  "SupersededGeneration",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** Stored projection data does not decode, including a record from a newer release. */
export class InvalidRecord extends Schema.TaggedError<InvalidRecord>()(
  "InvalidRecord",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** An input answered with an invalid offset, or a read that does not advance. */
export class InvalidSource extends Schema.TaggedError<InvalidSource>()(
  "InvalidSource",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** An output is closed, is not empty, or refused the append. */
export class OutputRejected extends Schema.TaggedError<OutputRejected>()(
  "OutputRejected",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/** The layers, stores or write path do not compose for this operation. */
export class UnsupportedComposition extends Schema.TaggedError<UnsupportedComposition>()(
  "UnsupportedComposition",
  reasonFields,
) {
  get isRetryable(): boolean {
    return false;
  }
}

/**
 * A process handler returned `wakeAt` with a time that is not a non-negative safe integer in epoch
 * milliseconds. `wakeAt` holds the value. Not retryable: the same data gives the same time again.
 */
export class InvalidWakeTime extends Schema.TaggedError<InvalidWakeTime>()("InvalidWakeTime", {
  ...reasonFields,
  // oxlint-disable-next-line effecttsgo/schema-number -- The reason reports NaN and infinite times as the handler returned them.
  wakeAt: Schema.Number,
}) {
  get isRetryable(): boolean {
    return false;
  }
}

/** Why a projection pass failed. Core errors are used directly where they say it. */
export const ProjectionFaultReason = Schema.Union([
  TokenConflict,
  HistoryUnavailable,
  InputNotFound,
  RetiredGeneration,
  RangeUnreproducible,
  IdentityMismatch,
  GenerationMismatch,
  SupersededGeneration,
  InvalidRecord,
  InvalidSource,
  OutputRejected,
  UnsupportedComposition,
  InvalidWakeTime,
  StorageFault,
  TransportFault,
  StreamBusy,
  DecodeFault,
  EncodeFault,
  InvalidStreamParams,
]);

export type ProjectionFaultReason = typeof ProjectionFaultReason.Type;

/** The `_tag` of a projection fault reason. `RunnerFailure.reason` holds one. */
export const ProjectionFaultReasonTag = Schema.Literals([
  "TokenConflict",
  "HistoryUnavailable",
  "InputNotFound",
  "RetiredGeneration",
  "RangeUnreproducible",
  "IdentityMismatch",
  "GenerationMismatch",
  "SupersededGeneration",
  "InvalidRecord",
  "InvalidSource",
  "OutputRejected",
  "UnsupportedComposition",
  "InvalidWakeTime",
  "StorageFault",
  "TransportFault",
  "StreamBusy",
  "DecodeFault",
  "EncodeFault",
  "InvalidStreamParams",
]);

export type ProjectionFaultReasonTag = typeof ProjectionFaultReasonTag.Type;

type ReasonTagOfUnion = ProjectionFaultReason["_tag"];

// The literal list must name every reason, and only reasons.
const reasonTagsMatch: [ReasonTagOfUnion] extends [ProjectionFaultReasonTag]
  ? [ProjectionFaultReasonTag] extends [ReasonTagOfUnion]
    ? true
    : false
  : false = true;

void reasonTagsMatch;

/** Whether a reason can succeed later. Core reasons without a retry property keep their old rule. */
const reasonRetryable = (reason: ProjectionFaultReason): boolean =>
  Match.valueTags(reason, {
    StorageFault: (fault) => fault.isRetryable,
    TransportFault: (fault) => fault.isRetryable,
    StreamBusy: () => true,
    DecodeFault: () => false,
    EncodeFault: () => false,
    InvalidStreamParams: () => false,
    TokenConflict: (fault) => fault.isRetryable,
    HistoryUnavailable: (fault) => fault.isRetryable,
    InputNotFound: (fault) => fault.isRetryable,
    RetiredGeneration: (fault) => fault.isRetryable,
    RangeUnreproducible: (fault) => fault.isRetryable,
    IdentityMismatch: (fault) => fault.isRetryable,
    GenerationMismatch: (fault) => fault.isRetryable,
    SupersededGeneration: (fault) => fault.isRetryable,
    InvalidRecord: (fault) => fault.isRetryable,
    InvalidSource: (fault) => fault.isRetryable,
    OutputRejected: (fault) => fault.isRetryable,
    UnsupportedComposition: (fault) => fault.isRetryable,
    InvalidWakeTime: (fault) => fault.isRetryable,
  });

/**
 * Phase says where the run stopped; a `checkpoint` failure means processing already completed.
 * `reason` is a tagged error: narrow it with `Effect.catchReason("ProjectionFault", tag, ...)`.
 */
export class ProjectionFault extends Schema.TaggedError<ProjectionFault>()("ProjectionFault", {
  phase: Schema.Literals(["load", "read", "pin", "handler", "checkpoint"]),
  input: Schema.optionalKey(Schema.String),
  reason: ProjectionFaultReason,
}) {
  /** The reason, as the JavaScript error cause. */
  override readonly cause = this.reason;

  override get message(): string {
    return this.reason.message;
  }

  get isRetryable(): boolean {
    return reasonRetryable(this.reason);
  }
}

const passesThrough = Schema.is(
  Schema.Union([StorageFault, TransportFault, StreamBusy, EncodeFault]),
);

/**
 * The reason for a failed output create or append. A storage or transport fault, `StreamBusy`
 * and `EncodeFault` say it themselves; any other rejection is `OutputRejected`.
 */
export const outputReason = (message: string, cause: Error): ProjectionFaultReason =>
  isStreamsFault(cause) || passesThrough(cause) ? cause : new OutputRejected({ message, cause });

/** Whether a wake time is a non-negative safe integer in epoch milliseconds. */
export const isValidWakeTime = (time: number): boolean => Number.isSafeInteger(time) && time >= 0;

/** The reason for a wake time that is not a non-negative safe integer in epoch milliseconds. */
export const invalidWakeTime = (wakeAt: number): InvalidWakeTime =>
  new InvalidWakeTime({
    wakeAt,
    message: `wakeAt must be a non-negative safe integer in epoch milliseconds, got ${wakeAt}`,
  });

/** The reason for an input stream that has no record. */
export const inputNotFound = (stream: string, cause: unknown): InputNotFound =>
  new InputNotFound({
    stream,
    message: `Input stream ${stream} does not exist. Create it before the first run.`,
    cause,
  });

/** Whether a fault says an input is missing: never created, deleted, or without its history. */
export const isInputLoss = (fault: ProjectionFault): boolean =>
  Predicate.isTagged(fault.reason, "HistoryUnavailable") ||
  Predicate.isTagged(fault.reason, "InputNotFound");
