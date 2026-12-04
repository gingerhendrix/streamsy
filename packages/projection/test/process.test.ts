/* oxlint-disable effecttsgo/strict-effect-provide -- Tests own the SQLite runtime and transaction instrumentation. */
import { expect, test } from "vitest";
import { asOwned } from "@streamsy/core/testing";
import { Array, Cause, Effect, Exit, Schema } from "effect";
import { Protocol, Streams, StreamsWriter } from "@streamsy/core/protocol";
import { Streamsy, MemoryStorage, StorageOwner } from "@streamsy/core";
import { Layer } from "effect";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { layerSqlite } from "./support/sqlite.ts";
import { defectMessage, withBoundary } from "./support/owner-parts.ts";
import * as Family from "./support/families.ts";

const input = Family.json("prepare-input", { schema: Schema.Finite });

const host = Family.withFamilies(layerSqlite());

class Sink extends Streamsy.json<Sink>()("process/Sink", "process/sink/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

test("process and prepare receive bound outputs; only the handler appends", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [2, 3]);
      const sink = yield* Sink;
      yield* sink.at({ id: "a" }).create();
      const address = Sink.address({ id: "a" });

      const projection = Projection.process({
        id: "process-outputs",
        inputs: { input },
        outputs: { sink: address },
        transaction: true,
        prepare: (_batch, _unit, { outputs }) => Effect.succeed(outputs.sink.id),
        process: (batch, _unit, { prepared, outputs }) => {
          expect(prepared).toBe(address.id);

          return Effect.gen(function* () {
            const { wire } = yield* outputs.sink.stream;

            if (!Array.isReadonlyArrayNonEmpty(batch.input.items)) return;
            yield* Streams.append(outputs.sink, batch.input.items).pipe(
              Effect.provideService(StreamsWriter, wire),
            );
          });
        },
      }).singleton;

      yield* Projection.run(projection);
      expect((yield* sink.at({ id: "a" }).collect()).items).toEqual([2, 3]);
    }).pipe(
      Effect.provide(
        asOwned(Protocol.bind(host, Streamsy.group(Sink)).pipe(Layer.provideMerge(host))),
      ),
    ),
  ));

test("process checks a declared output on another owner before invoking the handler", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [1]);
      let called = false;

      const projection = Projection.process({
        id: "process-foreign-output",
        inputs: { input },
        outputs: { sink: Sink.address({ id: "foreign" }) },
        transaction: true,
        process: () =>
          Effect.sync(() => {
            called = true;
          }),
      }).singleton;

      expect(defectMessage(yield* Projection.run(projection).pipe(Effect.exit))).toContain(
        "output process/sink/foreign is on storage owner memory:",
      );
      expect(called).toBe(false);
      expect((yield* (yield* CheckpointStore).load(projection)).token).toBe("0");
    }).pipe(
      // The types reject an output from another owner. `asOwned` stands for the two-host merge
      // that they cannot see, so the runtime check runs.
      Effect.provide(
        Layer.merge(
          host,
          asOwned(Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Sink))),
        ),
      ),
    ),
  ));

test("prepare runs outside the transaction and passes its result into process", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [2, 3]);
      const transaction = yield* StorageOwner;
      let inside = false;
      let preparedKey = "";
      let calls = 0;

      const projection = Projection.process({
        id: "prepared",
        inputs: { input },
        transaction: true,
        prepare: (batch, unit) =>
          Effect.sync(() => {
            expect(inside).toBe(false);
            preparedKey = unit.idempotencyKey;

            return Array.reduce(batch.input.items, 0, (sum, n) => sum + n);
          }),
        process: (_batch, unit, { prepared }) =>
          Effect.sync(() => {
            expect(inside).toBe(true);
            expect(unit.idempotencyKey).toBe(preparedKey);
            expect(prepared).toBe(5);
            calls += 1;
          }),
      }).singleton;

      yield* Projection.run(projection).pipe(
        withBoundary({
          withTransaction: (body) =>
            transaction.withTransaction(
              Effect.sync(() => {
                inside = true;
              }).pipe(
                Effect.andThen(body),
                Effect.ensuring(
                  Effect.sync(() => {
                    inside = false;
                  }),
                ),
              ),
            ),
        }),
      );
      expect(calls).toBe(1);
    }).pipe(Effect.provide(host)),
  ));

test("prepare, cleanup and outputs of process require transaction: true at run time", () => {
  const definition = {
    id: "prepare-check",
    params: {},
    inputs: { input },
    process: () => Effect.void,
  };

  // @ts-expect-error JavaScript callers still get the runtime check
  expect(() => Projection.process({ ...definition, prepare: () => Effect.void })).toThrow(
    "Projection prepare-check: prepare requires transaction: true.",
  );
  // @ts-expect-error JavaScript callers still get the runtime check
  expect(() => Projection.process({ ...definition, cleanup: () => Effect.void })).toThrow(
    "Projection prepare-check: cleanup requires transaction: true.",
  );
  // @ts-expect-error JavaScript callers still get the runtime check
  expect(() => Projection.process({ ...definition, transaction: false })).toThrow(
    "Projection prepare-check: transaction accepts only true.",
  );
  // @ts-expect-error commit was removed
  expect(() => Projection.process({ ...definition, commit: {} })).toThrow(
    "Projection prepare-check: commit was removed. Use transaction: true, or delete the field.",
  );
  expect(() =>
    Projection.process({ ...definition, transaction: true, prepare: () => Effect.void }),
  ).not.toThrow();
});

test("a prepare failure preserves the handler error and never enters the transaction", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Streams.create(input);
      yield* Streams.append(input, [1]);
      const transaction = yield* StorageOwner;
      let entered = false;
      let processed = false;

      const projection = Projection.process({
        id: "prepare-failed",
        inputs: { input },
        transaction: true,
        prepare: () => Effect.fail("prepare failed"),
        process: () =>
          Effect.sync(() => {
            processed = true;
          }),
      }).singleton;

      const result = yield* Projection.run(projection).pipe(
        withBoundary({
          withTransaction: (body) => {
            entered = true;

            return transaction.withTransaction(body);
          },
        }),
        Effect.result,
      );

      expect(result).toMatchObject({ _tag: "Failure", failure: "prepare failed" });
      expect(entered).toBe(false);
      expect(processed).toBe(false);
    }).pipe(Effect.provide(host)),
  ));

for (const extended of [false, true]) {
  test(`prepare repeats after a crash; range ${extended ? "extension changes" : "replay preserves"} the key`, () =>
    Effect.runPromise(
      Effect.gen(function* () {
        yield* Streams.create(input);
        yield* Streams.append(input, [1]);
        const store = yield* CheckpointStore;
        const keys: string[] = [];
        const batches: number[][] = [];
        let processed = 0;

        const declaration = Projection.process({
          id: "prepare-crash",
          inputs: { input },
          transaction: true,
          prepare: (batch, unit) =>
            Effect.sync(() => {
              keys.push(unit.idempotencyKey);
              batches.push([...batch.input.items]);

              return batch.input.items.length;
            }),
          process: (_batch, _unit, { prepared }) =>
            Effect.sync(() => {
              processed += prepared;
            }),
        });

        const crash = new Error("crash after prepare, before transaction");

        const exit = yield* Projection.run(declaration.singleton).pipe(
          withBoundary({
            withTransaction: () => Effect.die(crash),
          }),
          Effect.exit,
        );

        expect(Exit.isFailure(exit)).toBe(true);

        if (Exit.isFailure(exit)) expect(Cause.squash(exit.cause)).toBe(crash);
        expect(processed).toBe(0);
        expect((yield* store.load(declaration.singleton)).token).toBe("0");

        if (extended) yield* Streams.append(input, [2]);
        // Rebind after the simulated crash; only the host's stored checkpoint survives.
        yield* Projection.run(declaration.singleton);
        expect(keys).toHaveLength(2);
        expect(keys[1] === keys[0]).toBe(!extended);
        expect(batches).toEqual(extended ? [[1], [1, 2]] : [[1], [1]]);
        expect(processed).toBe(extended ? 2 : 1);
      }).pipe(Effect.provide(host)),
    ));
}
