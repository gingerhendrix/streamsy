import { Array, Cause, Option, Predicate, Schema } from "effect";
import { StorageFault } from "@streamsy/core";
import { NonRetryable, ProjectionFault, ProjectionFaultReasonTag } from "./fault.ts";
import type { RunnerFailure } from "./registry.ts";

/** The stored mark reason of a binding that a non-retryable handler error stopped. */
export const nonRetryableHandlerReason = "NonRetryableHandler";

const isMarkReason = Schema.is(
  Schema.Union([ProjectionFaultReasonTag, Schema.Literal(nonRetryableHandlerReason)]),
);

/** A stored reason from an older release, such as `token-conflict`, reads as no reason. */
export const knownMarkReason = (reason: Option.Option<string>): Option.Option<string> =>
  Option.filter(reason, isMarkReason);

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- A handler can fail with any value; this guard reads only its marker.
const marked = (error: unknown): boolean =>
  Predicate.hasProperty(error, NonRetryable) && error[NonRetryable] === true;

/** Reads the retry flag as core's `isRetryableFault` does: a boolean `isRetryable` that is `false`. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- A handler can fail with any value; this guard reads only its retry flag.
const flaggedNonRetryable = (error: unknown): boolean =>
  Predicate.hasProperty(error, "isRetryable") &&
  Predicate.isBoolean(error.isRetryable) &&
  !error.isRetryable;

/**
 * A handler error that stops its binding: one that carries the `NonRetryable` marker, or any
 * other failure whose `isRetryable` is `false`. A `ProjectionFault` or `StorageFault` keeps its
 * own stored reason, so it is not a handler stop.
 */
const nonRetryableHandler = (reason: Cause.Reason<unknown>): boolean =>
  Cause.isFailReason(reason) &&
  (marked(reason.error) ||
    (flaggedNonRetryable(reason.error) &&
      !Schema.is(ProjectionFault)(reason.error) &&
      !Schema.is(StorageFault)(reason.error)));

export const hasNonRetryableHandler = (cause: Cause.Cause<unknown>): boolean =>
  Array.some(cause.reasons, nonRetryableHandler);

/**
 * Unknown handler errors and defects retry. A failure stops work when it carries the
 * `NonRetryable` marker or its boolean `isRetryable` is `false`.
 */
export const retryable = (cause: Cause.Cause<unknown>): boolean =>
  !Array.some(
    cause.reasons,
    (reason) =>
      Cause.isFailReason(reason) && (marked(reason.error) || flaggedNonRetryable(reason.error)),
  );

export const runnerFailure = (cause: Cause.Cause<unknown>, at: number): RunnerFailure => ({
  at,
  isRetryable: retryable(cause),
  reason: Cause.findErrorOption(cause).pipe(
    Option.filter(Schema.is(ProjectionFault)),
    Option.map((fault) => fault.reason._tag),
  ),
  message: Cause.pretty(cause).slice(0, 1_000),
});
