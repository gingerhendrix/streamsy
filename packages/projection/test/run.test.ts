import { layer } from "@effect/vitest";
import * as FamilyFixture from "./support/families.ts";
import { expect } from "vitest";
import { Array, Cause, Deferred, Effect, Exit, Fiber, Option, Schema, Stream } from "effect";
import { Offset, StorageFault, type StreamsFault } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Streams, StreamsReader, type Reader } from "@streamsy/core/protocol";
import { SqlClient } from "effect/sql";
import { CheckpointStore, Projection, ProjectionFault } from "@streamsy/projection";
import { recordKey } from "@streamsy/projection/checkpoint";
import { layerSqlite } from "./support/sqlite.ts";
import { currentRecords, failCheckpointWrites, withRecords } from "./support/owner-parts.ts";
import { minimal, Numbers, Doubled } from "../src/examples/minimal.ts";
import {
  failAtSave,
  initialize,
  input,
  inspect,
  positives,
  readAll,
  type Services,
} from "./support/scenarios.ts";

const failure = <A, E>(
  body: Effect.Effect<A, E, Services | SqlClient.SqlClient | Numbers | Doubled>,
) =>
  Effect.gen(function* () {
    const result = yield* body.pipe(Effect.result);
    expect(result._tag).toBe("Failure");

    return result._tag === "Failure" ? Option.some(result.failure) : Option.none<E>();
  });

const fault = (value: Option.Option<unknown>): ProjectionFault => {
  const error = Option.getOrThrow(value);

  if (!Schema.is(ProjectionFault)(error)) throw new Error("Expected a ProjectionFault");

  return error;
};

const sum = Projection.fold({
  id: "sum",
  inputs: { input },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (total, { item }) => total + item,
}).singleton;

/** Substitutes the reader's `read` for one effect; every other operation is untouched. */
const withRead = <A, E, R>(
  body: Effect.Effect<A, E, R | StreamsReader>,
  read: (reader: Reader<StreamsFault>) => Reader<StreamsFault>["read"],
) =>
  Effect.gen(function* () {
    const reader = yield* StreamsReader;

    return yield* body.pipe(
      FamilyFixture.provideReader(StreamsReader.of({ ...reader, read: read(reader) })),
    );
  });

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a non-empty pass is progress even when its read is up to date", () =>
    Effect.gen(function* () {
      yield* initialize;
      const full = yield* Projection.pass(positives);
      expect(full.items).toBe(3);
      expect(full.status).toBe("committed");
      const empty = yield* Projection.pass(positives);
      expect(empty.status).toBe("caught-up");
      expect(empty.units).toBe(0);
      expect(empty.items).toBe(0);
      expect(empty.offsets).toEqual(full.offsets);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("run reaches caught-up through a trailing empty pass without losing totals", () =>
    Effect.gen(function* () {
      let reads = 0;
      yield* initialize;

      const result = yield* withRead(Projection.run(positives), (reader) => (id, options) => {
        reads += 1;

        return reader.read(id, options);
      });

      expect(result.status).toBe("caught-up");
      expect(result.units).toBe(1);
      expect(result.items).toBe(3);
      expect(reads).toBe(2);
      expect((yield* inspect).loaded.token).toBe("1");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1), Numbers, Doubled))((it) => {
  it.effect("zero-output unit advances the checkpoint without output progress", () =>
    Effect.gen(function* () {
      yield* initialize;
      const first = yield* Projection.pass(positives);
      const second = yield* Projection.pass(positives);
      expect(second.items).toBe(1);
      expect(second.offsets.input).not.toBe(first.offsets.input);
      const stored = yield* inspect;
      expect(stored.output).toEqual([1]);
      expect(stored.loaded.token).toBe("2");
      expect(Option.getOrThrow(stored.loaded.record).inputs).toEqual(second.offsets);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("first commit failure leaves no output and no record", () =>
    Effect.gen(function* () {
      yield* initialize;

      const failed = fault(
        yield* failAtSave.pipe(
          Effect.map((r) => (r._tag === "Failure" ? Option.some(r.failure) : Option.none())),
        ),
      );

      expect(failed.phase).toBe("checkpoint");
      const stored = yield* inspect;
      expect(Option.isNone(stored.loaded.record)).toBe(true);
      expect(stored.loaded.token).toBe("0");
      expect(stored.output).toEqual([]);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1), Numbers, Doubled))((it) => {
  it.effect("limit counts checkpoint transactions", () =>
    Effect.gen(function* () {
      yield* initialize;
      const limited = yield* Projection.run(positives, { limit: 2 });
      expect(limited.status).toBe("limit-reached");
      expect(limited.units).toBe(2);
      expect(limited.items).toBe(2);
      const rest = yield* Projection.run(positives);
      expect(rest.units).toBe(1);
      expect(rest.items).toBe(1);
      expect(rest.status).toBe("caught-up");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("identity mismatch on inputs stops without reset", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Projection.run(positives);
      const before = yield* inspect;
      const other = FamilyFixture.json("elsewhere", { schema: Schema.Finite });
      yield* Streams.create(other);

      const changed = Projection.process({
        transaction: true,
        id: positives.id,
        inputs: { input: other },
        process: () => Effect.void,
      }).singleton;

      const failed = fault(yield* failure(Projection.run(changed)));
      expect(failed.phase).toBe("load");
      expect(failed.reason._tag).toBe("IdentityMismatch");
      expect(yield* inspect).toEqual(before);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1), Numbers, Doubled))((it) => {
  it.effect("closed input drains before source-closed", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Streams.append(input, [], { close: true });
      const partial = yield* Projection.run(positives, { limit: 2 });
      expect(partial.status).toBe("limit-reached");
      expect(partial.items).toBe(2);
      const result = yield* Projection.run(positives);
      expect(result.status).toBe("source-closed");
      expect(result.items).toBe(1);
      expect((yield* inspect).output).toEqual([1, 3]);
      expect((yield* Projection.run(positives)).status).toBe("source-closed");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a close with no items gives one closed unit, including an empty stream", () =>
    Effect.gen(function* () {
      yield* Streams.create(input);
      const seen: { closed: boolean; items: readonly number[] }[] = [];

      const bound = Projection.process({
        id: "observe-close",
        inputs: { input },
        transaction: true,
        process: (batch) =>
          Effect.sync(() => {
            seen.push(batch.input);
          }),
      }).singleton;

      expect((yield* Projection.run(bound)).units).toBe(0);
      yield* Streams.append(input, [], { close: true });
      const ended = yield* Projection.run(bound);
      expect(ended.status).toBe("source-closed");
      expect(ended.units).toBe(1);
      expect(ended.items).toBe(0);
      expect(seen).toHaveLength(1);
      expect(seen[0]?.closed).toBe(true);
      expect(seen[0]?.items).toEqual([]);
      expect((yield* Projection.run(bound)).units).toBe(0);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a gone input runs a final empty unit and forgets by default", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Projection.pass(positives);
      yield* Streams.remove(input);
      const seen: boolean[] = [];

      const bound = Projection.process({
        id: positives.id,
        inputs: { input },
        transaction: true,
        process: (batch) =>
          Effect.sync(() => {
            seen.push(batch.input.gone === true);
          }),
      }).singleton;

      const ended = yield* Projection.run(bound);
      expect(ended.status).toBe("source-closed");
      expect(ended.units).toBe(1);
      expect(ended.items).toBe(0);
      expect(seen).toEqual([true]);
      expect((yield* inspect).loaded.token).toBe("0");
      const again = fault(yield* failure(Projection.run(bound)));
      expect(again.reason._tag).toBe("InputNotFound");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("after a gone input, run gives the state that the final unit committed", () =>
    Effect.gen(function* () {
      yield* initialize;
      const before = yield* Projection.run(sum);
      expect(before.state).toBe(3);
      yield* Streams.remove(input);

      const ended = yield* Projection.run(sum);
      expect(ended).toMatchObject({ status: "source-closed", units: 1, items: 0, state: 3 });
      expect(ended.offsets).toEqual(before.offsets);

      // The kernel forgot the binding, so a checkpoint read gives the initial state.
      const read = yield* Projection.saved(sum);
      expect(read.state).toBe(0);
      expect(read.offsets).toEqual({ input: "-1" });
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("the last follow element after a gone input holds the final committed state", () =>
    Effect.gen(function* () {
      yield* initialize;
      const before = yield* Projection.run(sum);
      yield* Streams.remove(input);

      const elements = yield* Projection.follow(sum).pipe(Stream.runCollect);
      expect(elements).toHaveLength(1);
      expect(elements[0]).toMatchObject({ status: "source-closed", units: 1, state: 3 });
      expect(elements[0]?.offsets).toEqual(before.offsets);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a forget retry gives the state and offsets of the ended record", () =>
    Effect.gen(function* () {
      yield* initialize;
      const before = yield* Projection.run(sum);
      yield* Streams.remove(input);
      const store = yield* CheckpointStore;

      const failed = yield* Projection.run(sum).pipe(
        Effect.provideService(CheckpointStore, {
          ...store,
          remove: () =>
            Effect.fail(
              new ProjectionFault({
                phase: "checkpoint",
                reason: new StorageFault({
                  operation: "test",
                  message: "forget failed",
                  isRetryable: true,
                }),
              }),
            ),
        }),
        Effect.result,
      );

      expect(failed._tag).toBe("Failure");

      const retried = yield* Projection.run(sum);
      expect(retried).toMatchObject({ status: "source-closed", units: 0, items: 0, state: 3 });
      expect(retried.offsets).toEqual(before.offsets);
      expect((yield* Projection.saved(sum)).state).toBe(0);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a 0.17 record at the zero offset loads unchanged and resumes after it", () =>
    Effect.gen(function* () {
      yield* initialize;
      const before = yield* Projection.run(sum);
      const sql = yield* SqlClient.SqlClient;
      const key = recordKey(Projection.key(sum));

      const rows = yield* sql<{
        readonly value: string;
      }>`SELECT owner_value AS value FROM streamsy_owner_records WHERE owner_key = ${key}`;

      const stored = Option.getOrThrow(Option.fromUndefinedOr(rows[0])).value;

      // 0.17 started an input at the zero offset, not "-1". Write the record it saved then.
      const legacy = stored
        .replace(/"input":"\d{16}_\d{16}"/, `"input":"${ZERO_OFFSET}"`)
        .replace(/"state":"3"/, '"state":"0"');

      expect(legacy).toContain(`"input":"${ZERO_OFFSET}"`);
      expect(legacy).toContain('"state":"0"');
      yield* sql`UPDATE streamsy_owner_records SET owner_value = ${legacy} WHERE owner_key = ${key}`;

      expect(yield* Projection.saved(sum)).toEqual({ state: 0, offsets: { input: ZERO_OFFSET } });
      const resumed = yield* Projection.run(sum);
      expect(resumed.state).toBe(3);
      expect(resumed.offsets).toEqual(before.offsets);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("invalid stored record stops", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Projection.run(positives);
      const sql = yield* SqlClient.SqlClient;
      const key = recordKey(Projection.key(positives));

      const rows = yield* sql<{
        readonly value: string;
      }>`SELECT owner_value AS value FROM streamsy_owner_records WHERE owner_key = ${key}`;

      const stored = Option.getOrThrow(Option.fromUndefinedOr(rows[0])).value;
      const bad = stored.replace(/"input":"\d{16}_\d{16}"/, '"input":"now"');
      expect(bad).not.toBe(stored);

      for (const value of ["{not json", '{"version":1,"record":{}}', bad]) {
        yield* sql`UPDATE streamsy_owner_records SET owner_value = ${value} WHERE owner_key = ${key}`;
        const failed = fault(yield* failure(Projection.run(positives)));
        expect(failed.phase).toBe("load");
        expect(failed.reason._tag).toBe("InvalidRecord");
      }
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("an invalid limit dies before reading", () =>
    Effect.gen(function* () {
      let reads = 0;
      yield* initialize;

      for (const options of [{ limit: 0 }, { limit: -1 }, { limit: Infinity }, { limit: 1.5 }]) {
        const exit = yield* withRead(
          Projection.run(positives, options),
          (reader) => (id, readOptions) => {
            reads += 1;

            return reader.read(id, readOptions);
          },
        ).pipe(Effect.exit);

        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
        expect(Cause.pretty(Exit.isFailure(exit) ? exit.cause : Cause.empty)).toContain(
          `limit must be a positive safe integer, got ${options.limit}`,
        );
      }

      expect(reads).toBe(0);
      expect(Option.isNone((yield* inspect).loaded.record)).toBe(true);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("compiled minimal example doubles three inputs", () =>
    Effect.gen(function* () {
      const result = yield* minimal;
      expect(result.status).toBe("caught-up");
      expect(result.items).toBe(3);
      expect(result.units).toBe(1);
      const doubled = FamilyFixture.json("doubled", { schema: Schema.Finite });
      expect(yield* readAll(doubled)).toEqual([2, 4, 6]);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("nonadvancing read is rejected without a commit", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Projection.run(positives);
      const before = (yield* inspect).loaded;
      // A read from "-1" has no earlier offset to check, so start from a saved offset.
      const from = Offset.make((yield* Projection.saved(positives)).offsets.input);
      yield* Streams.append(input, [4]);

      const failed = fault(
        yield* failure(
          withRead(
            Projection.run(positives),
            (reader) => (id, options) =>
              reader
                .read(id, options)
                .pipe(Effect.map((result) => ({ ...result, nextOffset: from }))),
          ),
        ),
      );

      expect(failed.phase).toBe("read");
      expect(failed.reason._tag).toBe("InvalidSource");
      expect(failed.input).toBe("input");
      expect((yield* inspect).loaded).toEqual(before);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("record change between load and transaction is a token conflict", () =>
    Effect.gen(function* () {
      yield* initialize;
      const services = yield* Effect.context<Services>();

      // A competing runner completes inside this runner's read window.
      const raced = <A, E>(pass: Effect.Effect<A, E, Services>) =>
        failure(
          withRead(
            pass,
            (reader) => (id, options) =>
              pass.pipe(
                FamilyFixture.provideReader(reader),
                Effect.provide(services),
                Effect.orDie,
                Effect.andThen(reader.read(id, options)),
              ),
          ),
        ).pipe(Effect.map(fault));

      const failed = yield* raced(Projection.pass(positives));
      expect(failed.phase).toBe("checkpoint");
      expect(failed.reason._tag).toBe("TokenConflict");
      const stored = yield* inspect;
      expect(stored.output).toEqual([1, 3]);
      expect(stored.loaded.token).toBe("1");
      // The loser of a fold race leaves the winner's state.
      expect((yield* raced(Projection.pass(sum))).reason._tag).toBe("TokenConflict");
      expect((yield* Projection.saved(sum)).state).toBe(3);
      expect((yield* (yield* CheckpointStore).load(sum)).token).toBe("1");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect(
    "two competing passes on one SQLite host: the second conflicts and output is not doubled",
    () =>
      Effect.gen(function* () {
        yield* initialize;
        const inside = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        const loaded = yield* Deferred.make<void>();
        const firstDone = yield* Deferred.make<void>();

        const gated = Projection.process({
          transaction: true,
          id: positives.id,
          inputs: { input },
          // Both runners load the old token before either SQL transaction starts.
          prepare: () =>
            Deferred.succeed(inside, undefined).pipe(Effect.andThen(Deferred.await(release))),
          process: (batch, unit) => positives.process(batch, unit),
        }).singleton;

        const first = yield* Effect.forkChild(Projection.pass(gated));
        yield* Deferred.await(inside);

        // Observe the second runner's load through the owner's records, which hold its checkpoint.
        const records = yield* currentRecords;

        const observing = withRecords({
          ...records,
          read: (key) =>
            records.read(key).pipe(Effect.tap(() => Deferred.succeed(loaded, undefined))),
        });

        const second = yield* Effect.forkChild(
          Projection.pass(
            Projection.process({
              transaction: true,
              id: positives.id,
              inputs: { input },
              prepare: () => Deferred.await(firstDone),
              process: (batch, unit) => positives.process(batch, unit),
            }).singleton,
          ).pipe(observing),
        );

        yield* Deferred.await(loaded);
        yield* Deferred.succeed(release, undefined);
        expect((yield* Fiber.join(first)).items).toBe(3);
        yield* Deferred.succeed(firstDone, undefined);
        const failed = fault(yield* failure(Fiber.join(second)));
        expect(failed.phase).toBe("checkpoint");
        expect(failed.reason._tag).toBe("TokenConflict");
        const stored = yield* inspect;
        expect(stored.output).toEqual([1, 3]);
        expect(stored.loaded.token).toBe("1");
      }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("handler failure rolls back the output append and the checkpoint", () =>
    Effect.gen(function* () {
      yield* initialize;

      class Boom extends Schema.TaggedError<Boom, { readonly brand: unique symbol }>()(
        "Boom",
        {},
      ) {}

      const failing = Projection.process({
        transaction: true,
        id: positives.id,
        inputs: { input },
        process: (batch, unit) => positives.process(batch, unit).pipe(Effect.andThen(new Boom())),
      }).singleton;

      const failed = yield* failure(Projection.run(failing));
      expect(Option.getOrThrow(failed)).toBeInstanceOf(Boom);
      const stored = yield* inspect;
      expect(stored.output).toEqual([]);
      expect(Option.isNone(stored.loaded.record)).toBe(true);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1), Numbers, Doubled))((it) => {
  it.effect("run without a limit drains more than one hundred server pages", () =>
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(
        input,
        Array.makeBy(101, (n) => n),
      );

      const projection = Projection.process({
        transaction: true,
        id: "uncapped",
        inputs: { input },
        process: () => Effect.void,
      }).singleton;

      const result = yield* Projection.run(projection);
      expect(result.status).toBe("caught-up");
      expect(result.units).toBe(101);
      expect(result.items).toBe(101);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a failed head check after lost history fails the pass without forgetting", () =>
    Effect.gen(function* () {
      yield* initialize;
      yield* Projection.run(positives);
      const before = yield* inspect;
      yield* Streams.remove(input);
      const reader = yield* StreamsReader;

      const checked = yield* Projection.run(positives).pipe(
        FamilyFixture.provideReader({
          ...reader,
          head: () =>
            Effect.fail(
              new StorageFault({
                operation: "head",
                message: "head unavailable",
                isRetryable: true,
              }),
            ),
        }),
        Effect.result,
      );

      expect(checked).toMatchObject({
        _tag: "Failure",
        failure: { reason: { _tag: "StorageFault" } },
      });
      expect(yield* inspect).toEqual(before);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a committed gone unit only retries forgetting after a remove failure", () =>
    Effect.gen(function* () {
      yield* initialize;
      let calls = 0;

      const bound = Projection.process({
        id: "gone-forget",
        inputs: { input },
        transaction: true,
        process: () =>
          Effect.sync(() => {
            calls += 1;
          }),
      }).singleton;

      yield* Projection.run(bound);
      yield* Streams.remove(input);
      expect(
        (yield* Projection.run(bound).pipe(
          failCheckpointWrites("remove", "forget failed"),
          Effect.result,
        ))._tag,
      ).toBe("Failure");
      expect(calls).toBe(2);
      expect((yield* Projection.run(bound)).units).toBe(0);
      expect(calls).toBe(2);
      expect((yield* (yield* CheckpointStore).load(bound)).token).toBe("0");
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a run against an input that was never created fails with InputNotFound", () =>
    Effect.gen(function* () {
      const missing = fault(yield* failure(Projection.run(sum)));
      const stream = sum.inputs.input.id;

      expect(missing).toMatchObject({
        phase: "read",
        input: "input",
        reason: {
          _tag: "InputNotFound",
          stream,
          message: `Input stream ${stream} does not exist. Create it before the first run.`,
        },
      });
      expect(missing.isRetryable).toBe(false);

      const created = yield* Projection.run(sum).pipe(
        Effect.catchReason("ProjectionFault", "InputNotFound", () =>
          Streams.create(input).pipe(Effect.andThen(Projection.run(sum))),
        ),
      );

      expect(created.state).toBe(0);
    }),
  );
});

layer(FamilyFixture.withFamilies(layerSqlite(1000), Numbers, Doubled))((it) => {
  it.effect("a checkpoint past a recreated input's tail fails with HistoryUnavailable", () =>
    Effect.gen(function* () {
      yield* initialize;
      expect((yield* Projection.run(sum)).state).toBe(3);
      yield* Streams.remove(input);
      yield* Streams.create(input);

      const lost = fault(yield* failure(Projection.run(sum)));
      expect(lost).toMatchObject({
        phase: "read",
        input: "input",
        reason: { _tag: "HistoryUnavailable" },
      });
      expect(lost.isRetryable).toBe(false);
    }),
  );
});
