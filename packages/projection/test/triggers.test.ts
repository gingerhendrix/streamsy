import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Deferred, Effect, Exit, Fiber, Layer, Option, Schema, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";
import { DurableState, Offset, StorageFault, StreamId, Streamsy, Frontier } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Protocol } from "@streamsy/core/protocol";
import { Projection, ProjectionWakeup } from "@streamsy/projection";
import { memoryHost } from "./support/memory-host.ts";
import { layerSqlite } from "./support/sqlite.ts";
import { eventually } from "./support/eventually.ts";
import { triggersOf } from "../src/triggers.ts";
import { encodeKey } from "../src/unit.ts";
import {
  currentStorage,
  currentOwner,
  currentRecords,
  currentMarks,
  withBoundary,
  withRecords,
  withStorage,
} from "./support/owner-parts.ts";

class Files extends Streamsy.json<Files>()("Triggers/Files", "folders/:folderId/files", {
  params: { folderId: Schema.String },
  schema: Schema.String,
}) {}

class Wake extends Frontier.stream<Wake>()("Triggers/Frontier", "wake") {}

class OtherFrontier extends Frontier.stream<OtherFrontier>()(
  "Triggers/OtherFrontier",
  "other-wake",
) {}

const group = Streamsy.group(Files, Wake, OtherFrontier);

const options = { triggers: [Wake, OtherFrontier] };

const key = (folderId: string) => JSON.stringify({ folderId });

const request = (folderId: string, wake: typeof Wake | typeof OtherFrontier = Wake) =>
  Effect.flatMap(
    Effect.service<Wake | OtherFrontier, Streamsy.StreamSingleton<Frontier.Event>>(wake),
    (service) =>
      service.singleton.append(
        DurableState.changes(wake.address({}), [
          DurableState.upsert("stream", {
            stream: Files.address({ folderId }).id,
            offset: Offset.make(ZERO_OFFSET),
          }),
        ]),
      ),
  );

const source = (folderId: string) =>
  Effect.gen(function* () {
    const files = yield* Files;
    yield* files.at({ folderId }).create();
    yield* files.at({ folderId }).append([folderId]);
  });

const counting = (
  id: string,
  work: (folderId: string) => Effect.Effect<void> = () => Effect.void,
) => {
  const runs: Array<string> = [];

  const projection = Projection.process({
    id,
    params: { folderId: Schema.String },
    inputs: { files: Files },
    process: (_batch, unit) =>
      Effect.sync(() => {
        runs.push(unit.params.folderId);
      }).pipe(Effect.andThen(work(unit.params.folderId))),
  });

  return { projection, runs };
};

for (const [name, host] of [
  ["memory", memoryHost()],
  ["sqlite", layerSqlite()],
] as const) {
  const bound = Protocol.bindOwned(host, group).pipe(Layer.provideMerge(host));

  for (const alarm of [false, true]) {
    layer(Projection.Registry.layer.pipe(Layer.provideMerge(bound)))((it) =>
      it.effect(
        `${name}: ${alarm ? "wakeup" : "process"} replays and rescans only its generation`,
        () =>
          Effect.gen(function* () {
            const projectionId = "generation-cursor";
            const stream = Wake.address({}).id;
            const prefix = "streamsy.projection.trigger.v1";
            const legacyKey = encodeKey([prefix, projectionId, stream]);
            const priorKey = encodeKey([prefix, projectionId, "1", stream]);
            const currentKey = encodeKey([prefix, projectionId, "2", stream]);

            yield* source("docs");
            yield* (yield* Wake).singleton.create();
            const { offset } = yield* request("docs");
            const records = yield* currentRecords;

            yield* records.write(legacyKey, offset);
            yield* records.write(priorKey, offset);

            const runs: Array<string> = [];

            const projection = Projection.process({
              id: projectionId,
              generation: 2,
              params: { folderId: Schema.String },
              inputs: { files: Files },
              process: (_batch, unit) =>
                Effect.sync(() => {
                  runs.push(unit.params.folderId);
                }),
            });

            const storage = yield* currentStorage;
            const reads: Array<string | undefined> = [];
            const registry = yield* Projection.Registry;
            const attachOptions = { triggers: [Wake], durable: true };

            const recording = withStorage({
              ...storage,
              messages: (streamId, range) => {
                if (streamId === stream) reads.push(range?.after);

                return storage.messages(streamId, range);
              },
            });

            const attach = alarm
              ? ProjectionWakeup.attach(projection, attachOptions).pipe(recording)
              : Layer.build(Projection.attach(projection, attachOptions)).pipe(
                  Effect.as(undefined),
                  recording,
                );

            const passed = registry.status.pipe(
              Effect.map(([runner]) => runner !== undefined && Option.isSome(runner.lastPassAt)),
            );

            const saved = records.read(currentKey);

            yield* Effect.scoped(
              Effect.gen(function* () {
                const wakeup = yield* attach;

                if (wakeup !== undefined) yield* wakeup.run;

                expect(yield* eventually(passed, (done) => done)).toBe(true);
                expect(runs).toEqual(["docs"]);
                expect(reads).toEqual([undefined]);
                expect(yield* saved).toEqual(Option.some(offset));
              }),
            );

            reads.length = 0;
            const restarted = yield* attach;

            if (restarted !== undefined) {
              expect(yield* restarted.next).toEqual(Option.none());
              yield* restarted.run;
            } else {
              yield* registry.retry(projection);
            }

            expect(yield* eventually(passed, (done) => done)).toBe(true);
            expect(reads).toEqual([offset]);
            expect(runs).toEqual(["docs"]);

            reads.length = 0;
            yield* registry.rescan(projection, Wake);

            if (restarted !== undefined) yield* restarted.run;

            expect(
              yield* eventually(saved, (position) => Option.contains(position, offset)),
            ).toEqual(Option.some(offset));
            expect(reads).toEqual([undefined]);
            expect(yield* records.read(priorKey)).toEqual(Option.some(offset));
            expect(yield* records.read(legacyKey)).toEqual(Option.some(offset));
          }),
      ),
    );
  }

  layer(bound)((it) =>
    it.effect(`${name}: a trigger starts and rescans at "-1", and a saved zero offset reads`, () =>
      Effect.gen(function* () {
        const wake = (yield* Wake).singleton;
        yield* wake.create();
        const records = yield* currentRecords;
        const marks = yield* currentMarks;
        const id = "start-cursor";
        const stream = Wake.address({}).id;
        const cursorKey = encodeKey(["streamsy.projection.trigger.v1", id, "1", stream]);
        const attach = triggersOf(id, 1, [Wake], (at) => Option.some([at, at] as const), marks);

        const triggers = yield* attach;
        // An empty trigger stream has no work, at either start cursor.
        yield* triggers.read;
        expect(yield* triggers.next).toBe(false);
        yield* triggers.rescan(stream);
        expect(yield* records.read(cursorKey)).toEqual(Option.some("-1"));
        expect(yield* triggers.next).toBe(false);

        const { offset } = yield* request("docs");
        expect(yield* triggers.next).toBe(true);
        yield* triggers.read;
        expect(yield* records.read(cursorKey)).toEqual(Option.some(offset));

        yield* triggers.rescan(stream);
        const rescanned = yield* attach;
        expect(yield* rescanned.next).toBe(true);
        yield* rescanned.read;
        expect(yield* records.read(cursorKey)).toEqual(Option.some(offset));

        // Versions up to 0.20 saved the zero offset before the first read.
        yield* records.write(cursorKey, ZERO_OFFSET);
        const upgraded = yield* attach;
        expect(yield* upgraded.next).toBe(true);
        yield* upgraded.read;
        expect(yield* records.read(cursorKey)).toEqual(Option.some(offset));
        expect(yield* upgraded.next).toBe(false);
      }),
    ),
  );

  layer(bound)((it) =>
    it.effect(
      `${name}: trigger cursors are cached after reading and committing, then reload on restart`,
      () =>
        Effect.gen(function* () {
          yield* (yield* Wake).singleton.create();
          yield* (yield* OtherFrontier).singleton.create();
          const records = yield* currentRecords;
          const reads = new Map<string, number>();
          const marks = yield* currentMarks;

          const attach = triggersOf(
            "cached-cursors",
            1,
            [Wake, OtherFrontier],
            (id) => Option.some([id, id] as const),
            marks,
          ).pipe(
            withRecords({
              ...records,
              read: (recordKey) =>
                Effect.suspend(() => {
                  reads.set(recordKey, (reads.get(recordKey) ?? 0) + 1);

                  return records.read(recordKey);
                }),
            }),
          );

          const triggers = yield* attach;
          expect(yield* triggers.next).toBe(false);
          expect(yield* triggers.next).toBe(false);
          yield* request("docs");
          yield* request("later", OtherFrontier);
          expect(yield* triggers.next).toBe(true);
          yield* triggers.read;
          expect((yield* marks.summary("cached-cursors", 0)).fresh).toBe(2);
          expect(yield* triggers.next).toBe(false);
          yield* triggers.read;
          expect([...reads.values()]).toEqual([1, 1]);

          const restarted = yield* attach;
          expect(yield* restarted.next).toBe(false);
          yield* restarted.read;
          expect([...reads.values()]).toEqual([2, 2]);
        }),
    ),
  );

  layer(bound)((it) =>
    it.effect(`${name}: interruption after trigger commit reloads the committed cursor`, () =>
      Effect.gen(function* () {
        yield* (yield* Wake).singleton.create();
        yield* request("docs");
        const boundary = yield* currentOwner;
        const marks = yield* currentMarks;

        const triggers = yield* triggersOf(
          "interrupted-cursor",
          1,
          [Wake],
          (id) => Option.some([id, id] as const),
          marks,
        ).pipe(
          withBoundary({
            withTransaction: (body) =>
              boundary.withTransaction(body).pipe(Effect.tap(() => Effect.interrupt)),
          }),
        );

        // Prime the in-memory cursor before the transaction advances the durable cursor.
        expect(yield* triggers.next).toBe(true);
        expect(Exit.isFailure(yield* Effect.exit(triggers.read))).toBe(true);
        expect(yield* triggers.next).toBe(false);
        expect((yield* marks.summary("interrupted-cursor", 0)).fresh).toBe(1);
      }),
    ),
  );

  layer(bound)((it) =>
    it.effect(`${name}: a later trigger read failure retains bindings already committed`, () =>
      Effect.gen(function* () {
        const { projection, runs } = counting("partial-trigger-read");
        yield* source("docs");
        yield* (yield* Wake).singleton.create();
        yield* (yield* OtherFrontier).singleton.create();
        yield* request("docs");
        const storage = yield* currentStorage;
        let broken = true;

        const runner = yield* ProjectionWakeup.attach(projection, {
          ...options,
          durable: false,
        }).pipe(
          withStorage({
            ...storage,
            record: (id) =>
              Effect.suspend(() => {
                if (id !== OtherFrontier.address({}).id || !broken) return storage.record(id);
                broken = false;

                return Effect.fail(
                  new StorageFault({
                    operation: "test.trigger",
                    message: "offline",
                    isRetryable: true,
                  }),
                );
              }),
          }),
        );

        expect(Exit.isFailure(yield* Effect.exit(runner.run))).toBe(true);
        expect(runs).toEqual([]);
        yield* runner.run;
        expect(runs).toEqual(["docs"]);
      }),
    ),
  );

  for (const durable of [true, false]) {
    layer(bound)((it) =>
      it.effect(`${name}: Bun trigger runs matched bindings (durable: ${durable})`, () =>
        Effect.gen(function* () {
          const { projection, runs } = counting("bun");
          yield* source("docs");
          yield* (yield* Wake).singleton.create();
          yield* Layer.build(Projection.attach(projection, { ...options, durable }));
          // The runner is already waiting. Only the frontier row commits after attachment.
          yield* request("docs");
          expect(
            yield* eventually(
              Effect.sync(() => runs.length),
              (n) => n === 1,
            ),
          ).toBe(1);
          expect(runs).toEqual(["docs"]);
        }),
      ),
    );

    layer(bound)((it) =>
      it.effect(
        `${name}: cursor survives runner restart; interrupted work is ${durable ? "recovered" : "lost"}`,
        () =>
          Effect.gen(function* () {
            const started = yield* Deferred.make<void>();
            let paused = true;

            const { projection, runs } = counting("restart", () =>
              paused
                ? Deferred.succeed(started, undefined).pipe(Effect.andThen(Effect.never))
                : Effect.void,
            );

            yield* source("docs");
            yield* source("later");
            yield* (yield* Wake).singleton.create();
            yield* request("docs");
            const scope = yield* Scope.fork(yield* Scope.Scope);

            const first = yield* ProjectionWakeup.attach(projection, { ...options, durable }).pipe(
              Scope.provide(scope),
            );

            expect(yield* first.next).toEqual(Option.some(0));
            const running = yield* first.run.pipe(Effect.forkChild);
            yield* Deferred.await(started);
            yield* Fiber.interrupt(running);
            yield* Scope.close(scope, Exit.void);
            paused = false;
            // This row is written with no runner subscribed at all.
            yield* request("later");
            // One runner for each projection id on an owner: close each before the next.
            const restarted = yield* Scope.fork(yield* Scope.Scope);

            const second = yield* ProjectionWakeup.attach(projection, { ...options, durable }).pipe(
              Scope.provide(restarted),
            );

            yield* second.run;
            expect(Array.filter(runs, (folder) => folder === "docs")).toHaveLength(durable ? 2 : 1);
            expect(Array.filter(runs, (folder) => folder === "later")).toHaveLength(1);
            expect(yield* second.next).toEqual(Option.none());
            yield* Scope.close(restarted, Exit.void);
            const third = yield* ProjectionWakeup.attach(projection, { ...options, durable });
            expect(yield* third.next).toEqual(Option.none());
            yield* third.run;
            expect(runs).toHaveLength(durable ? 3 : 2);
          }),
      ),
    );
  }

  layer(bound)((it) =>
    it.effect(
      `${name}: multiple triggers coalesce bindings; unmatched rows advance without a run`,
      () =>
        Effect.gen(function* () {
          const { projection, runs } = counting("matching");
          yield* source("docs");
          yield* (yield* Wake).singleton.create();
          yield* (yield* OtherFrontier).singleton.create();
          const runner = yield* ProjectionWakeup.attach(projection, options);
          yield* (yield* Wake).singleton.append(
            DurableState.changes(Wake.address({}), [
              DurableState.upsert("stream", {
                stream: StreamId.make("unmatched"),
                offset: Offset.make(ZERO_OFFSET),
              }),
            ]),
          );
          expect(yield* runner.next).toEqual(Option.some(0));
          yield* runner.run;
          expect(runs).toEqual([]);
          expect(yield* runner.next).toEqual(Option.none());
          yield* request("docs");
          yield* request("docs", OtherFrontier);
          yield* runner.run;
          expect(runs).toEqual(["docs"]);
          expect(yield* runner.next).toEqual(Option.none());
        }),
    ),
  );

  layer(bound)((it) =>
    it.effect(`${name}: a trigger failure backs off alone and new rows preserve its deadline`, () =>
      Effect.gen(function* () {
        const { projection, runs } = counting("backoff", (folder) =>
          folder === "broken" ? Effect.die("broken") : Effect.void,
        );

        for (const folder of ["broken", "healthy", "later"]) yield* source(folder);
        yield* (yield* Wake).singleton.create();
        const runner = yield* ProjectionWakeup.attach(projection, options);
        yield* request("broken");
        yield* request("healthy");
        expect(yield* runner.run).toEqual({ more: false });
        expect(runs).toEqual(["broken", "healthy"]);
        expect(yield* runner.next).toEqual(Option.some(1_000));
        yield* request("broken");
        yield* request("later");
        yield* runner.run;
        expect(runs).toEqual(["broken", "healthy", "later"]);
        expect(yield* runner.next).toEqual(Option.some(1_000));
        yield* TestClock.adjust(1_000);
        yield* runner.run;
        expect(runs).toEqual(["broken", "healthy", "later", "broken"]);
      }),
    ),
  );

  layer(Projection.Registry.layer.pipe(Layer.provideMerge(bound)))((it) => {
    it.effect(`${name}: trigger bindings share registry queue, failure, run and drop events`, () =>
      Effect.gen(function* () {
        const registry = yield* Projection.Registry;
        const snapshots: Array<{ active: number; queued: number }> = [];

        const projection = Projection.process({
          id: "trigger-registry",
          params: { folderId: Schema.String },
          inputs: { files: Files },
          process: (_batch, unit) =>
            Effect.gen(function* () {
              const status = (yield* registry.status)[0]!;
              snapshots.push({ active: status.active, queued: status.queued });

              if (unit.params.folderId === "broken") return yield* Effect.die("offline");

              return undefined;
            }),
        });

        yield* source("broken");
        yield* source("healthy");
        yield* (yield* Wake).singleton.create();
        const runner = yield* ProjectionWakeup.attach(projection, options);
        const pull = yield* Stream.toPull(registry.events);

        for (const folder of ["broken", "healthy", "gone"]) yield* request(folder);
        yield* runner.run;
        expect(snapshots).toEqual([
          { active: 1, queued: 2 },
          { active: 1, queued: 0 },
        ]);

        const events = yield* Stream.fromPull(Effect.succeed(pull)).pipe(
          Stream.take(3),
          Stream.runCollect,
        );

        expect(Array.map(events, (event) => event._tag)).toEqual(["Failed", "Dropped", "Ran"]);
        expect((yield* registry.status)[0]).toMatchObject({ active: 0, queued: 0 });
      }),
    );
  });

  for (const afterWrite of [false, true]) {
    for (const restart of [false, true]) {
      layer(bound)((it) =>
        it.effect(
          `${name}: failure ${afterWrite ? "after" : "before"} cursor write rolls back marks and cursor (${restart ? "restart" : "same runner"})`,
          () =>
            Effect.gen(function* () {
              const { projection, runs } = counting("atomic");
              yield* source("docs");
              yield* (yield* Wake).singleton.create();
              yield* request("docs");
              const records = yield* currentRecords;
              let failedKey = "";
              let fail = true;
              const scope = yield* Scope.fork(yield* Scope.Scope);

              const runner = yield* ProjectionWakeup.attach(projection, options).pipe(
                withRecords({
                  ...records,
                  write: (recordKey, encoded) =>
                    Effect.gen(function* () {
                      if (!fail) return yield* records.write(recordKey, encoded);
                      failedKey = recordKey;

                      if (afterWrite) yield* records.write(recordKey, encoded);

                      return yield* new StorageFault({
                        operation: "test.cursor",
                        message: "injected",
                        isRetryable: true,
                      });
                    }),
                }),
                Scope.provide(scope),
              );

              expect(Exit.isFailure(yield* Effect.exit(runner.run))).toBe(true);
              expect(runs).toEqual([]);
              expect(yield* records.read(failedKey)).toEqual(Option.none());
              const marks = yield* currentMarks;
              expect((yield* marks.read(projection.id, [key("docs")])).size).toBe(0);
              fail = false;

              // One runner for each projection id on an owner: a restart closes the first.
              if (restart) yield* Scope.close(scope, Exit.void);

              const recovered = restart
                ? yield* ProjectionWakeup.attach(projection, options)
                : runner;

              expect(yield* recovered.next).toEqual(Option.some(0));
              yield* recovered.run;
              expect(runs).toEqual(["docs"]);
              expect(yield* recovered.next).toEqual(Option.none());
            }),
        ),
      );
    }
  }
}
