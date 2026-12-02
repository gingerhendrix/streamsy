import { Data, DateTime, Predicate } from "effect";

/** A process handler's request to run again at an epoch-millisecond deadline. */
export interface WakeAt {
  readonly _tag: "WakeAt";
  readonly wakeAt: number;
}

const request = Data.taggedEnum<WakeAt>().WakeAt;

/**
 * Return this request from process; returning void clears the previous deadline. It never throws.
 * A time that is not a non-negative safe integer in epoch milliseconds fails the unit with a
 * `ProjectionFault` whose reason is `InvalidWakeTime`, before anything is committed.
 */
export const wakeAt = (time: number | DateTime.DateTime): WakeAt =>
  request({ wakeAt: Predicate.isNumber(time) ? time : DateTime.toEpochMillis(time) });

/** Internal: discard ordinary process return values while keeping wake requests. */
export const isWakeAt = (value: unknown): value is WakeAt => Predicate.isTagged(value, "WakeAt");
