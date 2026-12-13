import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Layer, Option, Record, Schema } from "effect";
import { Streamsy, StorageFault } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, ProjectionFault } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";

class Busy extends Streamsy.json<Busy>()("QuietInput/Busy", "quiet-input/busy/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Quiet extends Streamsy.json<Quiet>()("QuietInput/Quiet", "quiet-input/quiet/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Out extends Streamsy.json<Out>()("QuietInput/Out", "quiet-input/out/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

const memory = memoryHost();

const host = Protocol.bindOwned(memory, Streamsy.group(Busy, Quiet, Out)).pipe(
  Layer.provideMerge(memory),
);

const failure = new ProjectionFault({
  phase: "checkpoint",
  reason: new StorageFault({ operation: "test", message: "failed save", isRetryable: true }),
});

/** What the handler saw of the quiet input, and the key it saw it under. */
interface Seen {
  readonly from: string;
  readonly nextOffset: string;
  readonly upToDate: boolean;
  readonly items: ReadonlyArray<number>;
  readonly key: string;
}

/** The handler-visible slice of the quiet input. */
const seen = (
  slice: {
    readonly from: string;
    readonly nextOffset: string;
    readonly upToDate: boolean;
    readonly items: ReadonlyArray<number>;
  },
  key: string,
): Seen => ({
  from: slice.from,
  nextOffset: slice.nextOffset,
  upToDate: slice.upToDate,
  items: slice.items,
  key,
});

const create = (params: { id: string }) =>
  Effect.gen(function* () {
    yield* (yield* Busy).at(params).create();
    yield* (yield* Quiet).at(params).create();
  });

/** The checkpoint store with the final save of a unit failing, after the pin and append landed. */
const failingSettle = Effect.gen(function* () {
  const store = yield* CheckpointStore;

  return CheckpointStore.of({
    ...store,
    compareAndSet: (key, token, next) =>
      next.pending === undefined ? Effect.fail(failure) : store.compareAndSet(key, token, next),
  });
});

/**
 * A `mapAccumBatch` whose state and output both say whether the quiet input was up to date. With
 * `later`, a first unit commits before the unit under test, so the quiet input has an offset.
 */
const batchScenario = (later: boolean) =>
  Effect.gen(function* () {
    const params = { id: `batch-${later}` };
    yield* create(params);
    const calls: Array<Seen> = [];

    const binding = Projection.mapAccumBatch({
      id: `quiet-batch-${later}`,
      params: { id: Schema.String },
      inputs: { busy: Busy, quiet: Quiet },
      outputs: { out: Out },
      state: { initial: 0, schema: Schema.Finite },
      mapAccumBatch: (_state, batch, unit) => {
        calls.push(seen(batch.quiet, unit.idempotencyKey));
        const value = batch.quiet.upToDate ? 1 : 2;

        return [value, { out: [value] }];
      },
    }).at(params);

    if (later) {
      yield* (yield* Busy).at(params).append([0]);
      yield* Projection.pass(binding);
      calls.length = 0;
    }

    yield* (yield* Busy).at(params).append([1]);

    const failed = yield* Projection.pass(binding).pipe(
      Effect.provideService(CheckpointStore, yield* failingSettle),
      Effect.result,
    );

    expect(failed._tag).toBe("Failure");
    // New data on the quiet input before the retry. The retry must not read it.
    yield* (yield* Quiet).at(params).append([9]);
    yield* Projection.pass(binding);

    const out = yield* (yield* Out).at(params).collect();

    return { calls, state: (yield* Projection.saved(binding)).state, out: out.items };
  });

/** A plain `process` that fails after its effect on the first call of the unit under test. */
const processScenario = (later: boolean) =>
  Effect.gen(function* () {
    const params = { id: `process-${later}` };
    yield* create(params);
    const calls: Array<Seen> = [];
    let failing = false;

    const binding = Projection.process({
      id: `quiet-process-${later}`,
      params: { id: Schema.String },
      inputs: { busy: Busy, quiet: Quiet },
      process: (batch, unit) =>
        Effect.gen(function* () {
          calls.push(seen(batch.quiet, unit.idempotencyKey));

          if (!failing) return yield* Effect.void;
          failing = false;

          return yield* Effect.fail("failed after the external effect");
        }),
    }).at(params);

    if (later) {
      yield* (yield* Busy).at(params).append([0]);
      yield* Projection.pass(binding);
      calls.length = 0;
    }

    yield* (yield* Busy).at(params).append([1]);
    failing = true;
    expect((yield* Projection.pass(binding).pipe(Effect.result))._tag).toBe("Failure");
    yield* (yield* Quiet).at(params).append([9]);
    yield* Projection.pass(binding);

    return calls;
  });

layer(host)((it) => {
  for (const later of [false, true]) {
    const label = later ? "a later unit" : "the first unit";

    it.effect(`a retry of ${label} shows a quiet input as the first attempt saw it`, () =>
      Effect.gen(function* () {
        const { calls, state, out } = yield* batchScenario(later);

        expect(calls).toHaveLength(2);
        expect(calls[0]).toMatchObject({ items: [], upToDate: true });
        expect(calls[1]).toEqual(calls[0]);
        // The settled state agrees with the output that the first attempt appended.
        // A later unit follows a committed unit that also appended 1.
        expect(out).toEqual(later ? [1, 1] : [1]);
        expect(state).toBe(1);
      }),
    );

    it.effect(`a process retry of ${label} shows a quiet input as the first attempt saw it`, () =>
      Effect.gen(function* () {
        const calls = yield* processScenario(later);

        expect(calls).toHaveLength(2);
        expect(calls[0]).toMatchObject({ items: [], upToDate: true });
        expect(calls[1]).toEqual(calls[0]);
      }),
    );
  }

  it.effect("the pin keeps a quiet input out of the ranges that make the unit key", () =>
    Effect.gen(function* () {
      const params = { id: "pin" };
      yield* create(params);
      const store = yield* CheckpointStore;

      const binding = Projection.process({
        id: "quiet-pin",
        params: { id: Schema.String },
        inputs: { busy: Busy, quiet: Quiet },
        process: () => Effect.fail("stop after the pin"),
      }).at(params);

      yield* (yield* Busy).at(params).append([1]);
      yield* Projection.pass(binding).pipe(Effect.result);
      const record = Option.getOrThrow((yield* store.load(binding)).record);

      expect(Record.keys(record.pending?.ranges ?? {})).toEqual(["busy"]);
    }),
  );

  it.effect("current and run select the same ranges for a first unit with an empty input", () =>
    Effect.gen(function* () {
      const params = { id: "current" };
      yield* create(params);
      yield* (yield* Busy).at(params).append([1]);

      const binding = Projection.fold({
        id: "quiet-current",
        params: { id: Schema.String },
        inputs: { busy: Busy, quiet: Quiet },
        state: { initial: "", schema: Schema.String },
        fold: (_state, _entry, unit) =>
          `${Array.join(Record.keys(unit.ranges), ",")} ${unit.idempotencyKey}`,
      }).at(params);

      const current = yield* Projection.current(binding);
      const run = yield* Projection.run(binding);

      expect(current.state).toBe(run.state);
      expect(current.offsets).toEqual(run.offsets);
      // The empty input contributes no range but still moves off its unread start.
      expect(current.state.startsWith("busy ")).toBe(true);
      expect(current.offsets.quiet).not.toBe("-1");
    }),
  );
});
