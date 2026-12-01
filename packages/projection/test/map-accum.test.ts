import { it as baseIt, layer } from "@effect/vitest";
import { expect } from "vitest";
import { Cause, Effect, Exit, Layer, Schema } from "effect";
import { Streams } from "@streamsy/core/protocol";
import { Commit, Projection } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import * as Family from "./support/families.ts";
import { readAll } from "./support/scenarios.ts";

const input = Family.json("step-input", { schema: Schema.Finite });

const output = Family.json("step-output", { schema: Schema.Finite });

const other = Family.json("step-other", { schema: Schema.Finite });

const host = Family.withFamilies(memoryHost());

const outputs = {
  output: output,
  other: other,
};

layer(host)((it) => {
  it.effect("mapAccum threads the value and preserves entry and output order", () =>
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [1, 2, 3]);

      const projection = Projection.mapAccum({
        id: "ordered",
        params: {},
        inputs: { input },
        outputs,
        commit: Commit.producer,
        state: { schema: Schema.Finite, initial: 0 },
        mapAccum: (previous, { item }) => [
          previous + item,
          { output: [previous, previous + item] },
        ],
      }).at({});

      yield* Projection.run(projection);
      expect(yield* readAll(output)).toEqual([0, 1, 1, 3, 3, 6]);
      expect((yield* Projection.read(projection)).state).toBe(6);
    }),
  );
});

const emitLog = (split: boolean) =>
  Effect.gen(function* () {
    yield* Streams.create(input);
    yield* Streams.create(output);
    yield* Streams.create(other);

    const projection = Projection.emit({
      id: "split",
      params: {},
      inputs: { input },
      outputs,
      commit: Commit.producer,
      emit: ({ item }) =>
        item === 0 ? {} : item % 2 === 0 ? { output: [item, item * 10] } : { other: [item] },
    }).at({});

    yield* Streams.append(input, [0, 1, 2]);

    if (split) yield* Projection.run(projection);
    yield* Streams.append(input, [3, 4]);
    yield* Projection.run(projection);

    return { even: yield* readAll(output), odd: yield* readAll(other) };
  });

baseIt.effect(
  "emit permits missing keys, chooses one of two outputs, and is independent of unit size",
  () =>
    Effect.gen(function* () {
      const whole = yield* Effect.scoped(
        Layer.build(host).pipe(
          Effect.flatMap((services) => emitLog(false).pipe(Effect.provideContext(services))),
        ),
      );

      const split = yield* Effect.scoped(
        Layer.build(host).pipe(
          Effect.flatMap((services) => emitLog(true).pipe(Effect.provideContext(services))),
        ),
      );

      expect(whole).toEqual({ even: [2, 20, 4, 40], odd: [1, 3] });
      expect(split).toEqual(whole);
    }),
);

layer(host)((it) => {
  it.effect("undeclared output keys die at the adapter boundary", () =>
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [1]);

      const projection = Projection.emit({
        id: "invalid",
        params: {},
        inputs: { input },
        outputs,
        commit: Commit.producer,
        // @ts-expect-error exercise the runtime check for untyped callers
        emit: () => ({ output: [], unexpected: [1] }),
      }).at({});

      // The handler type allows only declared outputs, so an extra key is a defect.
      const exit = yield* Projection.run(projection).pipe(Effect.exit);
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      expect(Cause.pretty(Exit.isFailure(exit) ? exit.cause : Cause.empty)).toContain(
        "invalid output array: unexpected",
      );
    }),
  );
});
