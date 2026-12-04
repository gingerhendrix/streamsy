import { layer } from "@effect/vitest";
import { asOwned } from "@streamsy/core/testing";
import { expect, test } from "vitest";
import { DateTime, Effect, Layer, Option, Schema } from "effect";
import { TestClock } from "effect/testing";
import { SqlClient } from "effect/sql";
import { Streamsy, Frontier, StorageFault } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Projection,
  InvalidWakeTime,
  ProjectionFault,
  type Unit,
} from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import { layerSqlite } from "./support/sqlite.ts";
import { unitOf } from "../src/unit.ts";
import { failCheckpointWrites } from "./support/owner-parts.ts";

class Input extends Streamsy.json<Input>()("timers/Input", "timers/input", {
  schema: Schema.Finite,
}) {}

class Accepted extends Frontier.stream<Accepted>()("timers/Accepted", "timers/accepted") {}

const definition = { id: "timer", params: {}, inputs: { input: Input } };

const seed = Effect.gen(function* () {
  yield* TestClock.setTime(0);
  const input = (yield* Input).singleton;
  yield* input.create();
  yield* input.append([1]);
});

const memory = memoryHost();

const invalidTimes = [-1, 0.5, NaN, Infinity, -Infinity, Number.MAX_SAFE_INTEGER + 1];

/** The failure of a pass whose handler returned `wakeAt(time)`. */
const invalidWake = (time: number) =>
  new ProjectionFault({
    phase: "handler",
    reason: new InvalidWakeTime({
      wakeAt: time,
      message: `wakeAt must be a non-negative safe integer in epoch milliseconds, got ${time}`,
    }),
  });

const sqlite = layerSqlite();

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect(
      "a wake runs at its recorded time, moves, then clears when the handler returns void",
      () =>
        Effect.gen(function* () {
          yield* seed;

          const seen: Array<{
            unit: Unit;
            items: ReadonlyArray<number>;
            offsets: ReadonlyArray<string> | undefined;
          }> = [];

          const timer = Projection.process({
            ...definition,
            process: (batch, unit) =>
              Effect.sync(() => {
                seen.push({ unit, items: batch.input.items, offsets: batch.input.offsets });

                if (Option.isNone(unit.due)) return Projection.wakeAt(100);

                if (unit.due.value === 100) return Projection.wakeAt(200);

                return undefined;
              }),
          }).singleton;

          const initial = yield* Projection.run(timer);
          expect(initial.wakeAt).toEqual(Option.some(100));
          yield* TestClock.adjust(99);
          expect((yield* Projection.run(timer)).units).toBe(0);
          expect(seen).toHaveLength(1);
          yield* TestClock.adjust(1);
          const first = yield* Projection.run(timer);
          expect(first).toMatchObject({ status: "caught-up", units: 1, items: 0 });
          expect(first.offsets).toEqual(initial.offsets);
          expect(first.wakeAt).toEqual(Option.some(200));
          expect(seen[1]?.unit.due).toEqual(Option.some(100));
          expect(seen[1]?.unit.ranges).toEqual({});
          expect(seen[1]?.items).toEqual([]);
          expect(seen[1]?.offsets).toEqual([]);
          yield* TestClock.adjust(100);
          const last = yield* Projection.run(timer);
          expect(last.wakeAt).toEqual(Option.none());
          expect(seen[2]?.unit.due).toEqual(Option.some(200));
          expect(seen[2]?.unit.idempotencyKey).not.toBe(seen[1]?.unit.idempotencyKey);
          const record = Option.getOrThrow((yield* (yield* CheckpointStore).load(timer)).record);
          expect(record).not.toHaveProperty("wakeAt");
          expect(record).not.toHaveProperty("pending");
          expect((yield* Projection.run(timer)).units).toBe(0);
        }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("input before a wake moves or cancels it; input at the wake shares one unit", () =>
      Effect.gen(function* () {
        yield* seed;
        const seen: Array<{ due: Option.Option<number>; items: ReadonlyArray<number> }> = [];

        const timer = Projection.process({
          ...definition,
          process: (batch, unit) =>
            Effect.sync(() => {
              seen.push({ due: unit.due, items: batch.input.items });
              const item = batch.input.items[0];

              if (item === 1) return Projection.wakeAt(100);

              if (item === 2) return Projection.wakeAt(200);

              if (item === 3) return Projection.wakeAt(300);

              return undefined;
            }),
        }).singleton;

        const input = (yield* Input).singleton;
        yield* Projection.run(timer);
        yield* TestClock.adjust(50);
        yield* input.append([2]);
        expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.some(200));
        expect(seen[1]?.due).toEqual(Option.none());
        yield* TestClock.adjust(150);
        yield* input.append([3]);
        const combined = yield* Projection.run(timer);
        expect(combined).toMatchObject({ units: 1, items: 1 });
        expect(seen[2]).toEqual({ due: Option.some(200), items: [3] });
        yield* input.append([4]);
        expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.none());
        expect(seen[3]?.due).toEqual(Option.none());
      }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("a failed pinned due unit replays its due time and key, even after new input", () =>
      Effect.gen(function* () {
        yield* seed;
        const seen: Unit[] = [];
        let fail = true;

        const timer = Projection.process({
          ...definition,
          process: (_batch, unit) =>
            Effect.gen(function* () {
              if (Option.isNone(unit.due)) return Projection.wakeAt(100);
              seen.push(unit);

              if (fail) return yield* Effect.fail("crash after pin");

              return undefined;
            }),
        }).singleton;

        yield* Projection.run(timer);
        yield* TestClock.adjust(100);
        expect((yield* Projection.run(timer).pipe(Effect.result))._tag).toBe("Failure");
        const store = yield* CheckpointStore;
        const pinned = Option.getOrThrow((yield* store.load(timer)).record);
        expect(pinned.wakeAt).toBe(100);
        expect(pinned.pending).toEqual({ ranges: {}, due: 100 });
        yield* TestClock.adjust(400);
        yield* (yield* Input).singleton.append([2]);
        fail = false;
        const replay = yield* Projection.run(timer, { limit: 1 });
        expect(replay).toMatchObject({ units: 1, items: 0 });
        expect(seen[1]?.idempotencyKey).toBe(seen[0]?.idempotencyKey);
        expect(seen[1]?.due).toEqual(Option.some(100));
        expect(replay.wakeAt).toEqual(Option.none());
        expect((yield* Projection.run(timer, { limit: 1 })).items).toBe(1);
      }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect(
      "run without a limit commits at most one empty due unit per cycle; pass stays one step",
      () =>
        Effect.gen(function* () {
          yield* seed;

          const timer = Projection.process({
            ...definition,
            process: (_batch, unit) =>
              Effect.succeed(Projection.wakeAt(Option.getOrElse(unit.due, () => 0))),
          }).singleton;

          // The input unit does not consume the allowance for one empty due unit.
          const first = yield* Projection.run(timer);
          expect(first).toMatchObject({ units: 2, items: 1, status: "caught-up" });
          expect(first.wakeAt).toEqual(Option.some(0));
          expect((yield* Projection.run(timer)).units).toBe(1);
          const pass = yield* Projection.pass(timer);
          expect(pass).toMatchObject({ units: 1, items: 0, status: "committed" });
          expect(pass).not.toHaveProperty("wakeAt");
        }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("input units remain eligible after the cycle's empty due unit", () =>
      Effect.gen(function* () {
        yield* seed;
        const input = (yield* Input).singleton;
        const seen: Array<ReadonlyArray<number>> = [];

        const timer = Projection.process({
          ...definition,
          process: (batch) =>
            Effect.gen(function* () {
              seen.push(batch.input.items);

              if (batch.input.items.length === 0) yield* input.append([2]);

              return Projection.wakeAt(0);
            }),
        }).singleton;

        const progress = yield* Projection.run(timer);
        expect(progress).toMatchObject({ units: 3, items: 2, status: "caught-up" });
        expect(seen).toEqual([[1], [], [2]]);
        expect(progress.wakeAt).toEqual(Option.some(0));
      }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("a deadline after all inputs close still makes one empty due unit", () =>
      Effect.gen(function* () {
        yield* seed;
        const seen: Unit[] = [];

        const timer = Projection.process({
          ...definition,
          process: (_batch, unit) =>
            Effect.sync(() => {
              seen.push(unit);

              if (Option.isNone(unit.due)) return Projection.wakeAt(100);

              return undefined;
            }),
        }).singleton;

        yield* (yield* Input).singleton.append([], { close: true });
        expect((yield* Projection.run(timer)).status).toBe("source-closed");
        yield* TestClock.adjust(100);
        const due = yield* Projection.run(timer);
        expect(due).toMatchObject({ status: "source-closed", units: 1, items: 0 });
        expect(due.wakeAt).toEqual(Option.none());
        expect(seen[1]?.ranges).toEqual({});
        expect(seen[1]?.due).toEqual(Option.some(100));
      }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("ordinary process return values are discarded", () =>
      Effect.gen(function* () {
        yield* seed;

        const timer = Projection.process({
          ...definition,
          process: () => Effect.succeed(42),
        }).singleton;

        expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.none());
      }),
    );
  },
);

layer(asOwned(Protocol.bind(memory, Streamsy.group(Input)).pipe(Layer.provideMerge(memory))))(
  (it) => {
    it.effect("an invalid wake time fails the pass with InvalidWakeTime and commits nothing", () =>
      Effect.gen(function* () {
        yield* seed;
        let time = -1;

        const timer = Projection.process({
          ...definition,
          id: "invalid-wake",
          process: () => Effect.sync(() => Projection.wakeAt(time)),
        }).singleton;

        const store = yield* CheckpointStore;

        for (const invalid of invalidTimes) {
          time = invalid;
          const result = yield* Effect.result(Projection.run(timer));
          expect(result).toMatchObject({ _tag: "Failure", failure: invalidWake(invalid) });
          expect(result._tag === "Failure" && result.failure.isRetryable).toBe(false);
          // At-least-once pins the unit before the handler runs, as for any handler failure.
          // The checkpoint does not advance and records no wake.
          const record = Option.getOrThrow((yield* store.load(timer)).record);
          expect(record.inputs).toEqual({ input: record.pending?.ranges.input?.from });
          expect(record).not.toHaveProperty("wakeAt");
        }

        time = 100;
        const valid = yield* Projection.run(timer);
        expect(valid).toMatchObject({ units: 1, items: 1, wakeAt: Option.some(100) });
      }),
    );
  },
);

layer(
  asOwned(Protocol.bind(sqlite, Streamsy.group(Input, Accepted)).pipe(Layer.provideMerge(sqlite))),
)((it) => {
  it.effect("a failed transactional checkpoint rolls back SQL and keeps the old wake", () =>
    Effect.gen(function* () {
      yield* seed;
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("CREATE TABLE effects (due INTEGER NOT NULL)");

      const timer = Projection.process({
        ...definition,
        transaction: true,
        process: (_batch, unit) =>
          Effect.gen(function* () {
            if (Option.isNone(unit.due)) return Projection.wakeAt(100);
            const client = yield* SqlClient.SqlClient;
            yield* client`INSERT INTO effects (due) VALUES (${unit.due.value})`;

            return Projection.wakeAt(200);
          }),
      }).singleton;

      yield* Projection.run(timer);
      yield* TestClock.adjust(100);
      const store = yield* CheckpointStore;
      const before = yield* store.load(timer);

      const failure = new ProjectionFault({
        phase: "checkpoint",
        reason: new StorageFault({
          operation: "test",
          message: "checkpoint failed",
          isRetryable: true,
        }),
      });

      const result = yield* Projection.run(timer).pipe(
        failCheckpointWrites("storage", "checkpoint failed"),
        Effect.result,
      );

      expect(result).toMatchObject({ _tag: "Failure", failure });
      expect(yield* sql.unsafe("SELECT * FROM effects")).toEqual([]);
      expect(yield* store.load(timer)).toEqual(before);
      expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.some(200));
      expect(yield* sql.unsafe("SELECT * FROM effects")).toEqual([{ due: 100 }]);
    }),
  );

  it.effect("an invalid wake time rolls back a transaction and writes no frontier row", () =>
    Effect.gen(function* () {
      yield* seed;
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe("CREATE TABLE wake_effects (n INTEGER NOT NULL)");
      const accepted = (yield* Accepted).singleton;
      yield* accepted.create();
      const before = yield* accepted.head();
      let time = -1;

      const timer = Projection.process({
        ...definition,
        id: "invalid-wake-transaction",
        transaction: true,
        frontier: Accepted,
        process: () =>
          Effect.gen(function* () {
            const client = yield* SqlClient.SqlClient;
            yield* client`INSERT INTO wake_effects (n) VALUES (1)`;

            return Projection.wakeAt(time);
          }),
      }).singleton;

      const store = yield* CheckpointStore;

      for (const invalid of [-1, NaN]) {
        time = invalid;
        const result = yield* Effect.result(Projection.run(timer));
        expect(result).toMatchObject({ _tag: "Failure", failure: invalidWake(invalid) });
        expect(yield* sql.unsafe("SELECT * FROM wake_effects")).toEqual([]);
        expect(yield* accepted.head()).toEqual(before);
        expect(Option.isNone((yield* store.load(timer)).record)).toBe(true);
      }

      time = 100;
      expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.some(100));
      expect(yield* sql.unsafe("SELECT * FROM wake_effects")).toEqual([{ n: 1 }]);
    }),
  );

  it.effect(
    "a frontier stream gets no row for a due unit and retains a returned wake request",
    () =>
      Effect.gen(function* () {
        yield* seed;
        const accepted = (yield* Accepted).singleton;
        yield* accepted.create();

        const timer = Projection.process({
          ...definition,
          transaction: true,
          frontier: Accepted,
          process: (_batch, unit) =>
            Effect.succeed(Projection.wakeAt(Option.isNone(unit.due) ? 100 : 200)),
        }).singleton;

        expect((yield* Projection.run(timer)).wakeAt).toEqual(Option.some(100));
        const before = yield* accepted.head();
        yield* TestClock.adjust(100);
        const due = yield* Projection.run(timer);
        expect(due).toMatchObject({ units: 1, items: 0 });
        expect(due.wakeAt).toEqual(Option.some(200));
        expect(yield* accepted.head()).toEqual(before);
      }),
  );
});

test("wakeAt converts DateTime and keeps an invalid time without throwing", () => {
  expect(Projection.wakeAt(0).wakeAt).toBe(0);
  expect(Projection.wakeAt(DateTime.makeUnsafe(1000)).wakeAt).toBe(1000);

  for (const invalid of invalidTimes) expect(Projection.wakeAt(invalid).wakeAt).toBe(invalid);
});

test("non-timer unit keys retain their stored encoding", () => {
  const unit = unitOf("timer", 0, {}, {});
  expect(unit.idempotencyKey).toBe(JSON.stringify(["timer", "0", "{}", "{}"]));
  expect(unit.due).toEqual(Option.none());
  expect(unitOf("timer", 0, {}, {}, 100).idempotencyKey).not.toBe(unit.idempotencyKey);
});
