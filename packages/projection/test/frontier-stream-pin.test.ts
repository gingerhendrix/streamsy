import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Effect, Layer, Option, Schema } from "effect";
import { TestClock } from "effect/testing";
import { Streamsy, Frontier, StorageFault } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, ProjectionFault } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";

class Input extends Streamsy.json<Input>()("FrontierPin/Input", "frontier-pin/input/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Accepted extends Frontier.stream<Accepted>()(
  "FrontierPin/Accepted",
  "frontier-pin/wake/:id",
  {
    params: { id: Schema.String },
  },
) {}

const memory = memoryHost();

const host = Protocol.bindOwned(memory, Streamsy.group(Input, Accepted)).pipe(
  Layer.provideMerge(memory),
);

const failure = new ProjectionFault({
  phase: "checkpoint",
  reason: new StorageFault({ operation: "test", message: "failed save", isRetryable: true }),
});

/** What one handler call saw: the arguments an external effect would be keyed by. */
interface Call {
  readonly items: ReadonlyArray<number>;
  readonly due: Option.Option<number>;
  readonly key: string;
}

/** Fail where a crash would stop the unit, with every earlier write landed. */
type Stop = "before-handler" | "after-effect" | "after-append";

const seed = (params: { id: string }) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(0);
    const input = (yield* Input).at(params);
    yield* input.create();
    yield* (yield* Accepted).at(params).create();
    yield* input.append([1]);
  });

const frontierRows = (params: { id: string }) =>
  Effect.gen(function* () {
    return (yield* (yield* Accepted).at(params).collect()).items;
  });

/**
 * A nontransactional `process` with a frontier stream. With `wake`, the first unit asks for a
 * wake at 1, and the unit under test carries both the due wake and the input appended after it.
 */
const scenario = (stop: Stop, wake: boolean) =>
  Effect.gen(function* () {
    const params = { id: `${stop}-${wake}` };
    yield* seed(params);
    const store = yield* CheckpointStore;
    const calls: Array<Call> = [];
    let failing = false;

    const binding = Projection.process({
      id: `frontier-pin-${stop}-${wake}`,
      params: { id: Schema.String },
      inputs: { input: Input },
      frontier: Accepted,
      process: (batch, unit) =>
        Effect.gen(function* () {
          calls.push({ items: batch.input.items, due: unit.due, key: unit.idempotencyKey });

          if (failing && stop === "after-effect") {
            failing = false;

            return yield* Effect.fail("failed after the external effect");
          }

          return wake && Option.isNone(unit.due) ? Projection.wakeAt(1) : undefined;
        }),
    }).at(params);

    // A crash at `stop`: each write before it lands, and nothing after it runs.
    const crashing = CheckpointStore.of({
      ...store,
      compareAndSet: (key, token, next) => {
        if (stop === "before-handler" && next.pending !== undefined)
          return store.compareAndSet(key, token, next).pipe(Effect.andThen(Effect.fail(failure)));

        if (stop === "after-append" && next.pending === undefined) return Effect.fail(failure);

        return store.compareAndSet(key, token, next);
      },
    });

    yield* Projection.pass(binding);
    yield* TestClock.adjust(1);
    yield* (yield* Input).at(params).append([2]);
    failing = true;

    const failed = yield* Projection.pass(binding).pipe(
      Effect.provideService(CheckpointStore, crashing),
      Effect.result,
    );

    expect(failed._tag).toBe("Failure");
    // More input arrives before the retry. The retry must not read it.
    yield* (yield* Input).at(params).append([3]);
    yield* Projection.pass(binding);

    return { calls, rows: yield* frontierRows(params) };
  });

/** The unit under test, as its first handler call saw it. */
const expected = (wake: boolean) => ({
  items: [2],
  due: wake ? Option.some(1) : Option.none(),
});

layer(host)((it) => {
  for (const wake of [false, true]) {
    const label = wake ? " with a due wake" : "";

    it.effect(`a process with a frontier stream pins its unit before the handler${label}`, () =>
      Effect.gen(function* () {
        const { calls, rows } = yield* scenario("before-handler", wake);

        // The crash came after the pin and before the handler: one call for the unit, on retry.
        expect(calls).toHaveLength(2);
        expect(calls[1]).toMatchObject(expected(wake));
        expect(rows).toHaveLength(2);
      }),
    );

    it.effect(`a process with a frontier stream repeats its unit after its effect${label}`, () =>
      Effect.gen(function* () {
        const { calls, rows } = yield* scenario("after-effect", wake);

        expect(calls).toHaveLength(3);
        expect(calls[1]).toMatchObject(expected(wake));
        expect(calls[2]).toEqual(calls[1]);
        expect(rows).toHaveLength(2);
      }),
    );

    it.effect(`a process with a frontier stream repeats its unit after the append${label}`, () =>
      Effect.gen(function* () {
        const { calls, rows } = yield* scenario("after-append", wake);

        expect(calls).toHaveLength(3);
        expect(calls[1]).toMatchObject(expected(wake));
        expect(calls[2]).toEqual(calls[1]);
        // The retry appends no frontier row twice.
        expect(rows).toHaveLength(2);
      }),
    );
  }
});
