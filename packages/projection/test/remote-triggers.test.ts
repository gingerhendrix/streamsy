import { layer } from "@effect/vitest";
import { expect } from "vitest";
import {
  Array,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Schedule,
  Schema,
  Scope,
} from "effect";
import { TestClock } from "effect/testing";
import {
  InvalidReadRequest,
  StreamGone,
  DurableState,
  MemoryStorage,
  Offset,
  OffsetGone,
  StorageFault,
  StreamId,
  Streamsy,
  Frontier,
  TransportFault,
} from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Protocol } from "@streamsy/core/protocol";
import { BunStorage } from "@streamsy/storage/bun";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { triggersOf } from "../src/triggers.ts";
import { encodeKey } from "../src/unit.ts";
import { memoryHost } from "./support/memory-host.ts";
import { eventually } from "./support/eventually.ts";
import {
  currentStorage,
  currentOwner,
  currentRecords,
  currentMarks,
  withBoundary,
  withRecords,
  withStorage,
} from "./support/owner-parts.ts";

class Source extends Streamsy.json<Source>()("RemoteTriggers/Source", "source/:id", {
  params: { id: Schema.String },
  schema: Schema.String,
}) {}

class Wake extends Frontier.stream<Wake>()("RemoteTriggers/Frontier", "wake") {}

class OtherFrontier extends Frontier.stream<OtherFrontier>()(
  "RemoteTriggers/OtherFrontier",
  "other-wake",
) {}

class LocalFrontier extends Frontier.stream<LocalFrontier>()(
  "RemoteTriggers/LocalFrontier",
  "local-wake",
) {}

const remote = MemoryStorage.layerProtocol({ readLimit: 1 });

const host = (local: Layer.Layer<Layer.Success<ReturnType<typeof memoryHost>>, StorageFault>) =>
  Projection.Registry.layer.pipe(
    Layer.provideMerge(
      Layer.merge(
        Protocol.bind(local, Streamsy.group(Source, LocalFrontier)),
        Protocol.bind(remote, Streamsy.group(Wake, OtherFrontier)),
      ).pipe(Layer.provideMerge(local)),
    ),
  );

const source = (id: string) =>
  Effect.gen(function* () {
    const service = yield* Source;
    yield* service.at({ id }).create();
    yield* service.at({ id }).append([id]);
  });

const request = (id: string, wake: typeof Wake | typeof OtherFrontier = Wake) =>
  Effect.gen(function* () {
    const service = yield* Effect.service<
      Wake | OtherFrontier,
      Streamsy.StreamSingleton<Frontier.Event>
    >(wake);

    return yield* service.singleton.append(
      DurableState.changes(wake.address({}), [
        DurableState.upsert("stream", {
          stream: Source.address({ id }).id,
          offset: Offset.make(ZERO_OFFSET),
        }),
      ]),
    );
  });

const declaration = (id: string, seen: Array<string>, generation = 1) =>
  Projection.process({
    id,
    generation,
    params: { id: Schema.String },
    inputs: { source: Source },
    process: (_batch, unit) =>
      Effect.sync(() => {
        seen.push(unit.params.id);
      }),
  });

const match = (id: StreamId) => Option.some([id, id] as const);

const cursorKey = (projection: string, generation = 1) =>
  encodeKey([
    "streamsy.projection.trigger.v1",
    projection,
    String(generation),
    Wake.address({}).id,
  ]);

const offsetAt = (sequence: number) =>
  Offset.make(`${String(sequence).padStart(16, "0")}_${"0".repeat(16)}`);

const offline = new TransportFault({
  operation: "test.remote",
  reason: "request",
  message: "owner B offline",
});

const offsetGone = (id: StreamId) =>
  new OffsetGone({
    id,
    offset: Offset.make(ZERO_OFFSET),
    earliest: Offset.make("0000000000000009_0000000000000000"),
  });

for (const [label, local] of [
  ["memory", memoryHost()],
  [
    "sqlite",
    CheckpointStore.layer.pipe(
      Layer.provideMerge(BunStorage.layerProtocol({ client: { filename: ":memory:" } })),
    ),
  ],
] as const) {
  const testHost = host(local);

  const it = {
    effect: (
      name: string,
      run: () => Effect.Effect<void, unknown, Layer.Success<typeof testHost> | Scope.Scope>,
    ) => layer(testHost)((test) => test.effect(name, run)),
  };

  it.effect(`${label}: any unwrapped owner service keeps a wrapped local trigger local`, () =>
    Effect.gen(function* () {
      const storage = yield* currentStorage;
      const records = yield* currentRecords;
      const boundary = yield* currentOwner;
      const marks = yield* currentMarks;

      for (const keep of ["storage", "records", "boundary"] as const) {
        const triggers = yield* triggersOf(
          "wrapped",
          1,
          [LocalFrontier],
          match,
          marks,
          "wakeup",
        ).pipe(
          withStorage(keep === "storage" ? storage : { ...storage }),
          withRecords(keep === "records" ? records : { ...records }),
          withBoundary(keep === "boundary" ? boundary : { ...boundary }),
        );

        expect(triggers.status()).toEqual([
          { stream: LocalFrontier.address({}).id, failure: Option.none() },
        ]);
        expect(yield* triggers.next).toBe(false);
      }
    }),
  );

  for (const durable of [false, true]) {
    it.effect(
      `${label}: follower resumes within a generation and replays for a new one (${durable})`,
      () =>
        Effect.gen(function* () {
          yield* source("first");
          yield* source("second");
          const wake = (yield* Wake).singleton;
          yield* wake.create();
          const seen: Array<string> = [];
          const projection = declaration(`restart-${durable}`, seen);
          const parked = yield* Deferred.make<void>();
          const ended = yield* Deferred.make<void>();
          let polls = 0;
          const firstScope = yield* Scope.fork(yield* Scope.Scope);
          yield* Layer.build(Projection.attach(projection, { durable, triggers: [Wake] })).pipe(
            Scope.provide(firstScope),
            Effect.provideService(Wake, {
              owner: wake.owner,
              singleton: wake,
              wire: {
                ...wake.wire,
                readNext: (id, options) =>
                  Effect.sync(() => {
                    polls++;
                  }).pipe(
                    Effect.andThen(Deferred.succeed(parked, undefined)),
                    Effect.andThen(wake.wire.readNext(id, options)),
                    Effect.onInterrupt(() => Deferred.succeed(ended, undefined)),
                  ),
              },
            }),
          );
          yield* Deferred.await(parked);
          const appended = yield* request("first");
          expect(
            yield* eventually(
              Effect.sync(() => seen.length),
              (n) => n === 1,
            ),
          ).toBe(1);
          const records = yield* currentRecords;
          expect(yield* records.read(cursorKey(projection.id))).toEqual(
            Option.some(appended.offset),
          );
          yield* Scope.close(firstScope, Exit.void);
          yield* Deferred.await(ended);
          const stoppedPolls = polls;
          const appendedLater = yield* request("second");
          const secondScope = yield* Scope.fork(yield* Scope.Scope);
          const reads: Array<string | undefined> = [];
          yield* Layer.build(Projection.attach(projection, { durable, triggers: [Wake] })).pipe(
            Scope.provide(secondScope),
            Effect.provideService(Wake, {
              owner: wake.owner,
              singleton: wake,
              wire: {
                ...wake.wire,
                read: (id, options) => {
                  reads.push(options?.offset);

                  return wake.wire.read(id, options);
                },
              },
            }),
          );
          expect(
            yield* eventually(
              Effect.sync(() => seen.length),
              (n) => n === 2,
            ),
          ).toBe(2);
          expect(seen).toEqual(["first", "second"]);
          expect(reads[0]).toBe(appended.offset);
          expect(yield* records.read(cursorKey(projection.id))).toEqual(
            Option.some(appendedLater.offset),
          );
          expect(polls).toBe(stoppedPolls);
          yield* Scope.close(secondScope, Exit.void);

          const replayed: Array<string> = [];
          const next = declaration(projection.id, replayed, 2);
          // Exercise the trigger cursor with checkpoint-based startup replay disabled.
          yield* Layer.build(
            Projection.attach(next, {
              durable,
              triggers: [Wake],
              bindings: Effect.succeed([]),
            }),
          );
          expect(
            yield* eventually(
              Effect.sync(() => replayed.length),
              (n) => n === 2,
            ),
          ).toBe(2);
          expect(replayed).toEqual(["first", "second"]);
          expect(yield* records.read(cursorKey(next.id, next.generation))).toEqual(
            Option.some(appendedLater.offset),
          );
          expect(yield* records.read(cursorKey(projection.id))).toEqual(
            Option.some(appendedLater.offset),
          );
        }),
    );
  }

  it.effect(`${label}: process attachment drains all remote pages into bindings`, () =>
    Effect.gen(function* () {
      yield* (yield* Wake).singleton.create();

      for (const id of ["one", "two", "three"]) {
        yield* source(id);
        yield* request(id);
      }

      const seen: Array<string> = [];
      yield* Layer.build(
        Projection.attach(declaration("all-pages", seen), { durable: true, triggers: [Wake] }),
      );
      expect(
        yield* eventually(
          Effect.sync(() => seen.length),
          (n) => n === 3,
        ),
      ).toBe(3);
      expect(seen).toEqual(["one", "two", "three"]);
    }),
  );

  it.effect(`${label}: rescan waits for an in-flight remote page and persists "-1"`, () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();
      yield* request("one");
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();

      const triggers = yield* triggersOf("race", 1, [Wake], match, yield* currentMarks).pipe(
        Effect.provideService(Wake, {
          owner: wake.owner,
          singleton: wake,
          wire: {
            ...wake.wire,
            read: (id, options) =>
              wake.wire
                .read(id, options)
                .pipe(
                  Effect.tap(() =>
                    Deferred.succeed(entered, undefined).pipe(
                      Effect.andThen(Deferred.await(release)),
                    ),
                  ),
                ),
          },
        }),
      );

      const read = yield* triggers.readRemote.pipe(Effect.forkChild);
      yield* Deferred.await(entered);
      const reset = yield* triggers.rescan(Wake.address({}).id).pipe(Effect.forkChild);
      yield* Effect.yieldNow;
      expect(reset.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(release, undefined);
      yield* Fiber.join(read);
      yield* Fiber.join(reset);
      expect(yield* (yield* currentRecords).read(cursorKey("race"))).toEqual(Option.some("-1"));
      expect(yield* triggers.next).toBe(true);
    }),
  );

  for (const saved of ["-1", ZERO_OFFSET])
    it.effect(`${label}: a saved remote trigger cursor of ${saved} reads from the start`, () =>
      Effect.gen(function* () {
        yield* (yield* Wake).singleton.create();
        const { offset } = yield* request("one");
        const records = yield* currentRecords;
        const key = cursorKey(`saved-${saved}`);
        yield* records.write(key, saved);
        const marks = yield* currentMarks;
        const triggers = yield* triggersOf(`saved-${saved}`, 1, [Wake], match, marks);
        yield* triggers.readRemote;
        expect((yield* marks.summary(`saved-${saved}`, 0)).fresh).toBe(1);
        expect(yield* records.read(key)).toEqual(Option.some(offset));
      }),
    );

  it.effect(
    `${label}: remote pages use page cursors outside the local transaction; next reads no network`,
    () =>
      Effect.gen(function* () {
        const wake = (yield* Wake).singleton;
        yield* wake.create();
        const offsets: Array<string> = [];

        for (const id of ["one", "two", "three"]) offsets.push((yield* request(id)).offset);
        const marks = yield* currentMarks;
        const boundary = yield* currentOwner;
        let inTransaction = false;
        let reads = 0;

        const triggers = yield* triggersOf("pages", 1, [Wake], match, marks).pipe(
          Effect.provideService(Wake, {
            owner: wake.owner,
            singleton: wake,
            wire: {
              ...wake.wire,
              read: (id, options) => {
                expect(inTransaction).toBe(false);
                reads++;

                return wake.wire.read(id, options);
              },
            },
          }),
          withBoundary({
            withTransaction: (body) =>
              boundary.withTransaction(
                Effect.sync(() => {
                  inTransaction = true;
                }).pipe(
                  Effect.andThen(body),
                  Effect.ensuring(
                    Effect.sync(() => {
                      inTransaction = false;
                    }),
                  ),
                ),
              ),
          }),
        );

        expect(yield* triggers.next).toBe(true);
        expect(reads).toBe(0);
        const records = yield* currentRecords;

        for (let page = 0; page < 3; page++) {
          yield* triggers.readRemote;
          expect((yield* marks.summary("pages", 0)).fresh).toBe(page + 1);
          expect(yield* records.read(cursorKey("pages"))).toEqual(Option.some(offsets[page]));
          expect(yield* triggers.next).toBe(page < 2);
        }

        expect(reads).toBe(3);
      }),
  );

  it.effect(`${label}: a failed cursor commit rolls back remote marks and reloads the cursor`, () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();
      const appended = yield* request("atomic");
      const records = yield* currentRecords;
      const marks = yield* currentMarks;
      let broken = true;

      const triggers = yield* triggersOf("atomic", 1, [Wake], match, marks).pipe(
        withRecords({
          ...records,
          write: (key, value) =>
            records.write(key, value).pipe(
              Effect.andThen(
                Effect.suspend(() =>
                  broken
                    ? Effect.fail(
                        new StorageFault({
                          operation: "test.cursor",
                          isRetryable: true,
                          message: "rollback",
                        }),
                      )
                    : Effect.void,
                ),
              ),
            ),
        }),
      );

      expect((yield* Effect.flip(triggers.readRemote)).message).toBe("rollback");
      expect(yield* records.read(cursorKey("atomic"))).toEqual(Option.none());
      expect((yield* marks.summary("atomic", 0)).fresh).toBe(0);
      expect(yield* triggers.next).toBe(false);
      broken = false;
      yield* triggers.readRemote;
      expect((yield* marks.summary("atomic", 0)).fresh).toBe(1);
      expect(yield* records.read(cursorKey("atomic"))).toEqual(Option.some(appended.offset));
    }),
  );
}

const testHost = host(memoryHost());

const it = {
  effect: (
    name: string,
    run: () => Effect.Effect<void, unknown, Layer.Success<typeof testHost> | Scope.Scope>,
  ) => layer(testHost)((test) => test.effect(name, run)),
};

{
  it.effect(
    "B unavailable fails the pass after local bindings run, retries without a commit, and recovers",
    () =>
      Effect.gen(function* () {
        const wake = (yield* Wake).singleton;
        yield* wake.create();
        yield* source("remote");
        yield* request("remote");
        const seen: Array<string> = [];
        const projection = declaration("offline", seen);
        let broken = true;
        let reads = 0;
        let polls = 0;
        yield* Layer.build(
          Projection.attach(projection, {
            durable: true,
            triggers: [Wake],
            passRetry: Schedule.spaced("10 millis"),
          }),
        ).pipe(
          Effect.provideService(Wake, {
            owner: wake.owner,
            singleton: wake,
            wire: {
              ...wake.wire,
              read: (id, options) =>
                Effect.suspend(() => {
                  reads++;

                  return broken ? Effect.fail(offline) : wake.wire.read(id, options);
                }),
              readNext: (id, options) =>
                Effect.suspend(() => {
                  polls++;

                  return broken ? Effect.fail(offline) : wake.wire.readNext(id, options);
                }),
            },
          }),
        );
        const registry = yield* Projection.Registry;
        const status = registry.status.pipe(Effect.map((statuses) => statuses[0]!));
        expect((yield* eventually(status, (s) => s.state === "retrying")).state).toBe("retrying");
        yield* source("local");
        yield* TestClock.adjust("10 millis");
        expect(
          yield* eventually(
            Effect.sync(() => seen.includes("local")),
            (done) => done,
          ),
        ).toBe(true);
        expect((yield* status).failure).toMatchObject({
          value: { isRetryable: true, message: expect.stringContaining("wake") },
        });
        expect(reads).toBe(2);
        expect(polls).toBeLessThanOrEqual(2);
        broken = false;
        yield* TestClock.adjust("10 millis");
        expect(
          yield* eventually(
            Effect.sync(() => seen.includes("remote")),
            (done) => done,
          ),
        ).toBe(true);
        expect((yield* eventually(status, (s) => s.failures === 0)).state).toBe("running");
      }),
  );

  it.effect("a missing B stream is harmless and its later creation wakes A", () =>
    Effect.gen(function* () {
      yield* source("new");
      const seen: Array<string> = [];
      yield* Layer.build(
        Projection.attach(declaration("missing", seen), {
          triggers: [Wake],
          passRetry: Schedule.spaced("10 millis"),
        }),
      );
      const registry = yield* Projection.Registry;
      const status = registry.status.pipe(Effect.map((statuses) => statuses[0]!));
      expect(
        Option.isSome((yield* eventually(status, (s) => Option.isSome(s.lastPassAt))).lastPassAt),
      ).toBe(true);
      expect((yield* status).failures).toBe(0);
      yield* (yield* Wake).singleton.create();
      yield* request("new");
      yield* TestClock.adjust("10 millis");
      expect(
        yield* eventually(
          Effect.sync(() => seen.length),
          (n) => n === 1,
        ),
      ).toBe(1);
    }),
  );

  const stopReasons = {
    decode: "DecodeFault",
    cursor: "DecodeFault",
    request: "InvalidSource",
    offset: "HistoryUnavailable",
  } as const;

  for (const fault of ["decode", "cursor", "request", "offset"] as const) {
    it.effect(
      `${fault} faults stop only that remote trigger; rescan and retry clear the stop`,
      () =>
        Effect.gen(function* () {
          const wake = (yield* Wake).singleton;
          yield* wake.create();
          yield* (yield* OtherFrontier).singleton.create();
          yield* source("broken");
          yield* source("healthy");
          yield* request("broken");
          yield* request("healthy", OtherFrontier);
          let broken = true;
          const seen: Array<string> = [];
          const projection = declaration(`poison-${fault}`, seen);
          yield* Layer.build(
            Projection.attach(projection, { durable: true, triggers: [Wake, OtherFrontier] }),
          ).pipe(
            Effect.provideService(Wake, {
              owner: wake.owner,
              singleton: wake,
              wire: {
                ...wake.wire,
                read: (id, options) =>
                  broken && fault === "request"
                    ? Effect.fail(new InvalidReadRequest({ id, message: "bad request" }))
                    : broken && fault === "offset"
                      ? Effect.fail(offsetGone(id))
                      : wake.wire.read(id, options).pipe(
                          Effect.map((page) =>
                            !broken
                              ? page
                              : {
                                  ...page,
                                  ...(fault === "cursor"
                                    ? { nextOffset: "invalid" }
                                    : { messages: [{ data: new TextEncoder().encode("{}") }] }),
                                },
                          ),
                        ),
              },
            }),
          );
          const registry = yield* Projection.Registry;
          expect(
            yield* eventually(
              Effect.sync(() => seen.includes("healthy")),
              (done) => done,
            ),
          ).toBe(true);
          expect((yield* registry.status)[0]!.triggers[0]!.failure).toMatchObject({
            value: {
              reason: Option.some(stopReasons[fault]),
              isRetryable: false,
            },
          });
          expect(yield* (yield* currentRecords).read(cursorKey(projection.id))).toEqual(
            Option.none(),
          );
          yield* source("local");
          expect(
            yield* eventually(
              Effect.sync(() => seen.includes("local")),
              (done) => done,
            ),
          ).toBe(true);
          yield* registry.retry(projection);
          expect((yield* registry.status)[0]!.triggers[0]!.failure).toEqual(Option.none());
          yield* eventually(registry.status, (s) => Option.isSome(s[0]!.triggers[0]!.failure));
          broken = false;
          yield* registry.rescan(projection, Wake);
          expect(
            yield* eventually(
              Effect.sync(() => seen.includes("broken")),
              (done) => done,
            ),
          ).toBe(true);
          expect((yield* registry.status)[0]!.triggers[0]!.failure).toEqual(Option.none());
        }),
    );
  }

  it.effect("a remote trigger that a trim passed saves the start and reads again, once", () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();
      const records = yield* currentRecords;
      const reads: Array<string> = [];
      let isOffline = false;

      const triggers = yield* triggersOf("trimmed", 1, [Wake], match, yield* currentMarks).pipe(
        Effect.provideService(Wake, {
          owner: wake.owner,
          singleton: wake,
          wire: {
            ...wake.wire,
            read: (id, options) => {
              const offset = options?.offset ?? "-1";
              reads.push(offset);

              return isOffline && offset === "-1"
                ? Effect.fail(
                    new StorageFault({ operation: "read", message: "offline", isRetryable: true }),
                  )
                : wake.wire.read(id, options);
            },
          },
        }),
      );

      const saved = records.read(cursorKey("trimmed"));

      const through = (sequence: number) =>
        wake.wire.trim(Wake.address({}).id, { through: offsetAt(sequence) });

      yield* request("one");
      yield* triggers.readRemote;
      expect(yield* saved).toEqual(Option.some(offsetAt(1)));
      yield* request("two");
      yield* request("three");
      yield* through(2);

      // The read from the start fails: the start is saved, and the next pass goes on there.
      reads.length = 0;
      isOffline = true;
      expect((yield* Effect.result(triggers.readRemote))._tag).toBe("Failure");
      expect(yield* saved).toEqual(Option.some("-1"));
      isOffline = false;
      yield* triggers.readRemote;
      expect(yield* saved).toEqual(Option.some(offsetAt(3)));
      expect(reads).toEqual([offsetAt(1), "-1", "-1"]);

      // With nothing left, the cursor moves to the tail, and each pass then reads once.
      yield* request("four");
      yield* through(4);
      reads.length = 0;

      for (let pass = 0; pass < 5; pass++) yield* triggers.readRemote;
      expect(yield* saved).toEqual(Option.some(offsetAt(4)));
      expect(reads).toEqual([offsetAt(3), "-1", ...Array.makeBy(4, () => offsetAt(4))]);
      expect(triggers.status()[0]?.failure).toEqual(Option.none());
    }),
  );

  it.effect("a follower behind a trim restarts its trigger and does not loop", () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();

      for (const id of ["one", "two", "three"]) yield* source(id);
      const trimmed = yield* Deferred.make<void>();
      const reads: Array<string> = [];
      const seen: Array<string> = [];
      const projection = declaration("trimmed-follower", seen);
      yield* request("one");
      yield* Layer.build(Projection.attach(projection, { durable: true, triggers: [Wake] })).pipe(
        Effect.provideService(Wake, {
          owner: wake.owner,
          singleton: wake,
          wire: {
            ...wake.wire,
            read: (id, options) => {
              reads.push(options?.offset ?? "-1");

              return wake.wire.read(id, options);
            },
            // Hold the wait, so that the trim commits before the follower sees the appends.
            readNext: (id, options) =>
              Effect.andThen(Deferred.await(trimmed), wake.wire.readNext(id, options)),
          },
        }),
      );
      yield* eventually(
        Effect.sync(() => seen.length),
        (n) => n === 1,
      );
      yield* request("two");
      yield* request("three");
      yield* wake.wire.trim(Wake.address({}).id, { through: offsetAt(2) });
      reads.length = 0;
      yield* Deferred.succeed(trimmed, undefined);
      yield* eventually(
        Effect.sync(() => seen.length),
        (n) => n === 2,
      );
      // The trim removed the row of `two`, so nothing wakes that binding.
      expect(seen).toEqual(["one", "three"]);
      const registry = yield* Projection.Registry;
      expect((yield* registry.status)[0]!.triggers[0]!.failure).toEqual(Option.none());
      yield* TestClock.adjust("10 minutes");
      expect(Array.filter(reads, (offset) => offset === "-1")).toHaveLength(1);
      expect(yield* (yield* currentRecords).read(cursorKey(projection.id))).toEqual(
        Option.some(offsetAt(3)),
      );
    }),
  );

  it.effect("a remote reader that loses the start as well stops its trigger", () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();
      yield* source("one");
      yield* request("one");
      const trimmed = yield* Deferred.make<void>();
      let isTrimmed = false;
      let failed = 0;
      const seen: Array<string> = [];
      const projection = declaration("follower-offset-gone", seen);
      yield* Layer.build(Projection.attach(projection, { durable: true, triggers: [Wake] })).pipe(
        Effect.provideService(Wake, {
          owner: wake.owner,
          singleton: wake,
          wire: {
            ...wake.wire,
            read: (id, options) =>
              Effect.suspend(() =>
                isTrimmed ? Effect.fail(offsetGone(id)) : wake.wire.read(id, options),
              ),
            readNext: (id) =>
              Effect.andThen(
                Deferred.await(trimmed),
                Effect.suspend(() => {
                  failed += 1;

                  return Effect.fail(offsetGone(id));
                }),
              ),
          },
        }),
      );
      const registry = yield* Projection.Registry;
      const records = yield* currentRecords;
      yield* eventually(
        Effect.sync(() => seen.length),
        (n) => n === 1,
      );
      const saved = yield* records.read(cursorKey(projection.id));
      expect(Option.isSome(saved)).toBe(true);

      isTrimmed = true;
      yield* Deferred.succeed(trimmed, undefined);

      const status = yield* eventually(registry.status, (s) =>
        Option.isSome(s[0]!.triggers[0]!.failure),
      );

      expect(status[0]!.triggers[0]!.failure).toMatchObject({
        value: { reason: Option.some("HistoryUnavailable"), isRetryable: false },
      });
      // A wait that parked before the first pass fails at an old cursor, so it counts too.
      const before = failed;
      yield* TestClock.adjust("10 minutes");
      expect(failed).toBe(before);
      // It saved the start and read once more before it stopped.
      expect(yield* records.read(cursorKey(projection.id))).toEqual(Option.some("-1"));
    }),
  );

  it.effect(
    "a failing remote still attempts later remote pages; gone streams keep their cursor",
    () =>
      Effect.gen(function* () {
        const wake = (yield* Wake).singleton;
        yield* wake.create();
        yield* (yield* OtherFrontier).singleton.create();
        yield* request("one");
        yield* request("two", OtherFrontier);
        const marks = yield* currentMarks;

        const triggers = yield* triggersOf("partial", 1, [Wake, OtherFrontier], match, marks).pipe(
          Effect.provideService(Wake, {
            owner: wake.owner,
            singleton: wake,
            wire: { ...wake.wire, read: () => Effect.fail(offline) },
          }),
        );

        expect((yield* Effect.flip(triggers.readRemote)).isRetryable).toBe(true);
        expect((yield* marks.summary("partial", 0)).fresh).toBe(1);
        expect(yield* triggers.next).toBe(false);

        const gone = yield* triggersOf("gone", 1, [Wake], match, marks).pipe(
          Effect.provideService(Wake, {
            owner: wake.owner,
            singleton: wake,
            wire: { ...wake.wire, read: (id) => Effect.fail(new StreamGone({ id })) },
          }),
        );

        yield* gone.readRemote;
        expect(yield* gone.next).toBe(false);
        expect(yield* (yield* currentRecords).read(cursorKey("gone"))).toEqual(Option.none());
      }),
  );
}

const sharedRemote = MemoryStorage.layerProtocol();

// The inputs and the trigger both live on the remote owner, as in the WS-4 probe.
const remoteOwnerHost = Projection.Registry.layer.pipe(
  Layer.provideMerge(
    Protocol.bind(sharedRemote, Streamsy.group(Source, Wake)).pipe(
      Layer.provideMerge(memoryHost()),
    ),
  ),
);

layer(remoteOwnerHost)((test) =>
  test.effect("the follower reads each commit from the offset the last answer gave (WS-4)", () =>
    Effect.gen(function* () {
      const wake = (yield* Wake).singleton;
      yield* wake.create();
      // Each readNext offset, and the offsets that differ from the previous answer's nextOffset.
      const calls: Array<string> = [];
      const stale: Array<string> = [];
      let answered: string | undefined;
      const seen: Array<string> = [];
      yield* Layer.build(
        Projection.attach(declaration("ws4", seen), { durable: true, triggers: [Wake] }),
      ).pipe(
        Effect.provideService(Wake, {
          owner: wake.owner,
          singleton: wake,
          wire: {
            ...wake.wire,
            readNext: (id, options) =>
              Effect.suspend(() => {
                calls.push(options.offset);

                if (answered !== undefined && options.offset !== answered)
                  stale.push(options.offset);

                return wake.wire.readNext(id, options).pipe(
                  Effect.tap((page) =>
                    Effect.sync(() => {
                      answered = page.nextOffset;
                    }),
                  ),
                );
              }),
          },
        }),
      );
      yield* eventually(
        Effect.sync(() => calls.length),
        (n) => n > 0,
      );

      for (let commit = 1; commit <= 10; commit++) {
        const id = `s${commit}`;
        yield* source(id);
        yield* wake.append(
          DurableState.changes(Wake.address({}), [
            DurableState.upsert("stream", {
              stream: Source.address({ id }).id,
              offset: Offset.make(ZERO_OFFSET),
            }),
          ]),
        );
        yield* eventually(
          Effect.sync(() => seen.includes(id)),
          (done) => done,
        );

        // Let the passes and the follower settle before the next commit.
        for (let turn = 0; turn < 200; turn++) yield* Effect.yieldNow;
      }

      expect(seen).toHaveLength(10);
      expect(stale).toEqual([]);
      expect(calls).toHaveLength(11);
    }),
  ),
);
