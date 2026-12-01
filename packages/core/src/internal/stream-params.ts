import { Effect, Predicate, Schema } from "effect";
import { InvalidStreamParams } from "../fault.ts";

/**
 * Throw a params failure from a synchronous binding such as `at(params)`. The throw is a
 * `RangeError` whose `cause` is the typed failure, so `resolveParams` can recover it.
 */
export const throwInvalidStreamParams = (error: InvalidStreamParams): never => {
  throw new RangeError(error.message, { cause: error });
};

const isInvalidStreamParams = Schema.is(InvalidStreamParams);

/**
 * Run a throwing params binding inside an Effect. A params failure becomes
 * `InvalidStreamParams` in `E`; any other throw is a defect.
 */
export const resolveParams = <A>(bind: () => A): Effect.Effect<A, InvalidStreamParams> =>
  Effect.suspend(() => {
    try {
      return Effect.succeed(bind());
    } catch (thrown) {
      return Predicate.hasProperty(thrown, "cause") && isInvalidStreamParams(thrown.cause)
        ? Effect.fail(thrown.cause)
        : Effect.die(thrown);
    }
  });
