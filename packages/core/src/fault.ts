import { Predicate, Schema } from "effect";

export class StorageFault extends Schema.TaggedError<StorageFault>()("StorageFault", {
  operation: Schema.String,
  message: Schema.String,
  isRetryable: Schema.Boolean,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

export class EncodeFault extends Schema.TaggedError<EncodeFault>()("EncodeFault", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

export class DecodeFault extends Schema.TaggedError<DecodeFault>()("DecodeFault", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/**
 * A stream param value cannot form a stream id, for example a value that contains `/` or is
 * empty. `stream` is the route template and `parameter` names the param.
 */
export class InvalidStreamParams extends Schema.TaggedError<InvalidStreamParams>()(
  "InvalidStreamParams",
  {
    stream: Schema.String,
    parameter: Schema.String,
    message: Schema.String,
  },
) {}

/** Failures of the remote boundary; protocol rejections have their own typed errors. */
export class TransportFault extends Schema.TaggedError<TransportFault>()("TransportFault", {
  operation: Schema.String,
  reason: Schema.Literals(["request", "response", "decode", "configuration"]),
  /** HTTP status of the response, when available. */
  status: Schema.optionalKey(Schema.Int),
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {
  /** Failed requests, 429s and 5xx responses can succeed later. */
  get isRetryable(): boolean {
    return (
      this.reason === "request" ||
      (this.status !== undefined && (this.status === 429 || this.status >= 500))
    );
  }
}

export const StreamsFault = Schema.Union([StorageFault, TransportFault]);

export type StreamsFault = typeof StreamsFault.Type;

/** A storage or transport failure, as opposed to a protocol rejection. */
export const isStreamsFault = Schema.is(StreamsFault);

/**
 * True for an error that can succeed later: any error with a boolean `isRetryable` that is
 * `true`, such as a `StorageFault`, a `TransportFault` or a `ProjectionFault`.
 */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- This public guard reads the retry flag of any failure.
export const isRetryableFault = (error: unknown): boolean =>
  Predicate.hasProperty(error, "isRetryable") &&
  Predicate.isBoolean(error.isRetryable) &&
  error.isRetryable;
