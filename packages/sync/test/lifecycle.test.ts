import {
  DecodeFault,
  DurableState,
  MemoryStorage,
  Offset,
  OffsetGone,
  type StartOffset,
  InvalidStreamParams,
  StreamAddress,
  StreamNotFound,
  Streamsy,
  TransportFault,
  Frontier,
} from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import { View, ViewDataFault } from "@streamsy/views";
import {
  Cause,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Option,
  Queue,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import {
  type CommitDiagnostics,
  layerForMemory,
  makeEngine,
  type Instrumentation,
} from "../src/engine.ts";
import { QueryInternals } from "../src/query.ts";
import {
  MutationOutcomeUnknown,
  MutationUnconfirmed,
  Sync,
  SyncStreamFault,
} from "../src/testing.ts";
import { inScope } from "./support/scope.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncTest/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
  strict: true,
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const items = View.from(Items, "item");

const all = Sync.query({ name: "all", args: Items.paramCodecs, view: items });

class Refusal extends Schema.TaggedError<Refusal, { readonly brand: unique symbol }>()(
  "SyncTestRefusal",
  {
    message: Schema.String,
  },
) {}

/** A transient fault: `isRetryableFault` accepts it, so the default `retry.while` retries it. */
class Transport extends Schema.TaggedError<Transport, { readonly brand: unique symbol }>()(
  "SyncTestTransport",
  {},
) {
  get isRetryable(): boolean {
    return true;
  }
}

const withMemory = <A, E>(
  program: Effect.Effect<A, E, Items | Sync.Engine | Sync.MemoryHost | Scope.Scope>,
  options: Omit<Sync.Options<typeof streams>, "streams"> = {},
) =>
  program.pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(Sync.layerMemory({ streams, ...options }), TestClock.layer())),
    Effect.runPromise,
  );

/** A logger that keeps the first part of each message. */
const collect = (into: unknown[]) =>
  Logger.make((options) => {
    into.push([options.message].flat()[0]);
  });

const first = <A>(
  entry: Sync.EntryHandle<A>,
  when: (result: Sync.Result<A>) => boolean = () => true,
) => entry.results.pipe(Stream.filter(when), Stream.runHead, Effect.map(Option.getOrThrow));

const waitStatus = (engine: Sync.Engine["Service"], checks: (status: Sync.Status) => boolean) =>
  Effect.gen(function* () {
    let status = yield* engine.status;

    while (!checks(status)) {
      yield* Effect.yieldNow;
      status = yield* engine.status;
    }

    return status;
  });

const put = Effect.fn("SyncTest.put")(function* (total: number, txid?: string) {
  const state = yield* Items;
  const address = Items.address(params);
  const options = txid === undefined ? {} : { headers: { txid } };

  return yield* state
    .at(params)
    .append(
      DurableState.changes(address, [DurableState.upsert("item", { id: "i1", total }, options)]),
    );
});

test("layerMemory shares the append service and marks an empty stream caught up", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const id = Items.address(params).id;
      const entry = yield* engine.entry(all, params);
      expect(yield* first(entry)).toEqual({
        rows: [],
        pending: false,
        offsets: { [id]: ZERO_OFFSET },
      });
      expect((yield* engine.status).streams).toEqual([
        {
          id,
          offset: ZERO_OFFSET,
          caughtUp: true,
          online: true,
          closed: false,
          failure: undefined,
        },
      ]);

      const appended = yield* put(4);
      expect(Frontier.token(Items.address(params), appended)).toEqual({
        stream: id,
        offset: appended.offset,
      });

      yield* Sync.settled;
      expect(Option.getOrThrow(yield* entry.current).offsets[id]).toBe(appended.offset);

      const applied = yield* first(
        entry,
        (result) => Offset.compare(result.offsets[id]!, appended.offset) >= 0,
      );

      expect(applied.rows).toEqual([{ id: "i1", total: 4 }]);
      expect(yield* entry.current).toEqual(Option.some(applied));
    }),
  ));

/** An offset in another server's format. Offsets are opaque, so none is the Streamsy zero offset. */
const foreignOffset = (offset: string) => Offset.make(`pos-${offset}`);

/** The memory server's offset for a `foreignOffset` one. */
const local = (offset: StartOffset): StartOffset =>
  offset.startsWith("pos-") ? Offset.make(offset.slice(4)) : offset;

test("marks an empty stream caught up when the server's offsets are not in the Streamsy format", () =>
  Effect.gen(function* () {
    const wire = failingReader((source) => ({
      head: (id) =>
        Effect.map(source.head(id), (head) => ({ ...head, offset: foreignOffset(head.offset) })),
      read: (id, options) =>
        Effect.map(
          source.read(id, {
            ...options,
            offset: options?.offset === undefined ? undefined : local(options.offset),
          }),
          (result) => ({ ...result, nextOffset: foreignOffset(result.nextOffset) }),
        ),
      readNext: (id, options) =>
        Effect.map(
          source.readNext(id, { ...options, offset: local(options.offset) }),
          (result) => ({
            ...result,
            nextOffset: foreignOffset(result.nextOffset),
          }),
        ),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const id = Items.address(params).id;
      const entry = yield* engine.entry(all, params);

      // Nothing appends, so only the empty catch-up read can mark the replica caught up.
      yield* Sync.settled.pipe(Effect.timeout("2 seconds"));

      const offset = foreignOffset(ZERO_OFFSET);
      expect((yield* engine.status).streams).toEqual([
        { id, offset, caughtUp: true, online: true, closed: false, failure: undefined },
      ]);
      expect(yield* first(entry)).toEqual({ rows: [], pending: false, offsets: { [id]: offset } });
    }).pipe(Effect.provide(layerForMemory({ streams }).pipe(Layer.provideMerge(wire))));
  }).pipe(Effect.scoped, Effect.runPromise));

test("retries transport faults with one txid and leaves the optimistic row visible while unknown", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const attempts: string[] = [];

      const mutate = Sync.mutation({
        name: "retry-once",
        error: Refusal,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 4 }),
        send: (_args, { txid }) =>
          Effect.gen(function* () {
            attempts.push(txid);

            if (attempts.length === 1) return yield* new Transport();

            return Frontier.token(Items.address(params), yield* put(4, txid));
          }),
      });

      const caller = yield* engine.mutate(mutate, {}).pipe(Effect.forkChild);
      const status = yield* waitStatus(engine, (s) => s.pending[0]?.state === "unknown");
      expect(status.pending[0]?.txid).toBe(attempts[0]);
      expect((yield* first(entry)).rows).toEqual([{ id: "i1", total: 4 }]);

      yield* TestClock.adjust(100);
      yield* Fiber.join(caller);

      expect(attempts).toEqual([status.pending[0]?.txid, status.pending[0]?.txid]);
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "i1", total: 4 }], pending: false });
    }),
  ));

test("exhaustion rolls back the unknown outcome and records MutationOutcomeUnknown", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const attempts: string[] = [];

      const mutate = Sync.mutation({
        name: "exhausted",
        error: Refusal,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 2 }),
        send: (_args, { txid }) =>
          Effect.suspend(() => {
            attempts.push(txid);

            return Effect.fail(new Transport());
          }),
      });

      const caller = yield* Effect.flip(engine.mutate(mutate, {})).pipe(Effect.forkChild);
      yield* waitStatus(engine, (s) => s.pending[0]?.state === "unknown");
      expect(yield* first(entry)).toMatchObject({ pending: true, rows: [{ id: "i1", total: 2 }] });

      yield* TestClock.adjust(50);
      const failure = yield* Fiber.join(caller);

      expect(attempts).toEqual([attempts[0], attempts[0]]);
      expect(failure).toBeInstanceOf(MutationOutcomeUnknown);
      expect(failure).toMatchObject({ mutation: "exhausted", txid: attempts[0], attempts: 2 });
      expect(failure).toHaveProperty("cause", new Transport());
      expect(Schema.is(MutationOutcomeUnknown)(failure) && failure.isRetryable).toBe(false);
      expect(yield* engine.status).toMatchObject({
        pending: [],
        lastFailure: { error: failure, query: undefined },
      });
      expect(yield* first(entry)).toMatchObject({ rows: [], pending: false });
    }),
    { retry: { send: { schedule: Schedule.max([Schedule.spaced(50), Schedule.recurs(1)]) } } },
  ));

test("optimistic can open a replica and replay after its first catch-up", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const gate = yield* Deferred.make<void>();
      const initialReadings: Array<number | undefined> = [];

      const mutate = Sync.mutation({
        name: "open-from-mutation",
        error: Schema.Never,
        optimistic: (tx) => {
          const { item } = tx.at(Items, params);
          initialReadings.push(item.get("i1")?.total);
          item.update("i1", { total: 4 });
        },
        send: (_args, { txid }) =>
          Effect.gen(function* () {
            yield* Deferred.await(gate);

            return Frontier.token(Items.address(params), yield* put(4, txid));
          }),
      });

      const caller = yield* engine.mutate(mutate, {}).pipe(Effect.forkChild);
      yield* waitStatus(engine, (s) => s.streams[0]?.caughtUp === true);
      expect(initialReadings).toEqual([undefined, 1]);

      const entry = yield* engine.entry(all, params);
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "i1", total: 4 }], pending: true });
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(caller);
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "i1", total: 4 }], pending: false });
    }),
  ));

test("closing an entry's scope twice releases it once, and reacquiring within linger reuses the circuit", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const [firstHandle, releaseFirst] = yield* inScope(engine.entry(all, params));
      const initial = yield* first(firstHandle);
      const [secondHandle, releaseSecond] = yield* inScope(engine.entry(all, { ...params }));
      expect(Option.getOrThrow(yield* secondHandle.current)).toBe(initial);

      yield* releaseFirst;
      yield* releaseFirst;
      yield* TestClock.adjust(200);
      expect(Option.getOrThrow(yield* secondHandle.current)).toBe(initial);

      yield* releaseSecond;
      yield* TestClock.adjust(50);
      const [reacquired, releaseReacquired] = yield* inScope(engine.entry(all, params));
      expect(Option.getOrThrow(yield* reacquired.current)).toBe(initial);
      yield* TestClock.adjust(50);
      yield* releaseReacquired;
      yield* TestClock.adjust(100);
      yield* Sync.settled;

      expect(yield* firstHandle.current).toEqual(Option.none());
      expect(yield* Stream.runHead(firstHandle.results)).toEqual(Option.none());
      // The transition that closes the entry also stops the replica: one linger, not two.
      expect((yield* engine.status).streams).toEqual([]);

      const fresh = yield* engine.entry(all, params);
      expect(yield* first(fresh)).not.toBe(initial);
    }),
    { linger: 100 },
  ));

test("engine scope close interrupts lingering workers before the Views host is disposed", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const scope = yield* Scope.make("parallel");

      const context = yield* Layer.buildWithScope(
        Sync.layerMemory({ streams, linger: 100 }),
        scope,
      );

      const state = yield* Effect.provideContext(Items, context);
      const engine = yield* Effect.provideContext(Sync.Engine, context);
      yield* state.at(params).create();

      let circuitCloses = 0;

      const internals = all[QueryInternals];

      const tracked: typeof all = {
        ...all,
        [QueryInternals]: {
          ...internals,
          open: (...args) =>
            internals.open(...args).pipe(
              Effect.map((circuit) => ({
                ...circuit,
                close: Effect.sync(() => {
                  circuitCloses++;
                }).pipe(Effect.andThen(circuit.close)),
              })),
            ),
        },
      };

      const [entry, release] = yield* inScope(engine.entry(tracked, params));
      yield* first(entry);
      yield* release;
      yield* Scope.close(scope, Exit.void);

      yield* TestClock.adjust(1_000);
      expect(circuitCloses).toBe(0);
      expect(yield* Stream.runHead(entry.results)).toEqual(Option.none());
    }).pipe(Effect.provide(TestClock.layer())),
  ));

test("one circuit's apply or seed fault leaves a neighboring circuit live", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;

      const requirePositive = View.fn("sync/require-positive", 1, (total: number) => {
        if (total < 0) throw new TypeError("negative total");

        return total;
      });

      const checked = Sync.query({
        name: "checked",
        args: Items.paramCodecs,
        view: items.select((item) => ({ total: requirePositive(item.total) })),
      });

      const good = yield* engine.entry(all, params);
      yield* first(good);
      const bad = yield* engine.entry(checked, params);
      expect((yield* first(bad)).rows).toEqual([{ total: 1 }]);
      yield* put(-1);

      const failure = yield* Effect.flip(Stream.runLast(bad.results));
      expect(failure).toBeInstanceOf(ViewDataFault);
      expect((yield* engine.status).lastFailure).toMatchObject({
        error: failure,
        query: "checked",
      });
      expect((yield* first(good, (result) => result.rows[0]?.total === -1)).rows).toEqual([
        { id: "i1", total: -1 },
      ]);
      expect((yield* engine.status).online).toBe(true);

      const seedFailure = yield* engine.entry({ ...checked, name: "broken-seed" }, params);
      expect(yield* Effect.flip(Stream.runHead(seedFailure.results))).toBeInstanceOf(ViewDataFault);
      expect((yield* engine.status).lastFailure).toMatchObject({ query: "broken-seed" });
      yield* put(6);
      expect((yield* first(good, (result) => result.rows[0]?.total === 6)).rows).toEqual([
        { id: "i1", total: 6 },
      ]);
    }),
  ));

const disconnected = new TransportFault({
  operation: "read",
  reason: "request",
  message: "offline",
});

const failingReader = (
  decorate: (wire: Items["Service"]["wire"]) => Partial<Items["Service"]["wire"]>,
) =>
  Layer.effect(
    Items,
    Effect.map(Items, (state) => ({ ...state, wire: { ...state.wire, ...decorate(state.wire) } })),
  ).pipe(Layer.provide(MemoryStorage.layer(streams)));

/** Sync.layer that offers each commit, with its diagnostics, to `commits`. */
const instrumented = (
  options: Sync.Options<typeof streams>,
  commits: Queue.Queue<CommitDiagnostics>,
) =>
  Layer.effect(
    Sync.Engine,
    Effect.map(
      makeEngine(options, { onCommit: (commit) => void Queue.offerUnsafe(commits, commit) }),
      (made) => made.service,
    ),
  );

test("reports offline during retries and confirms a pending write on recovery", () =>
  Effect.gen(function* () {
    const resume = yield* Deferred.make<void>();
    const attemptedOffsets: string[] = [];
    let available = false;

    const commits = yield* Queue.unbounded<CommitDiagnostics>();

    const wire = failingReader((source) => ({
      readNext: (id, options) =>
        Effect.gen(function* () {
          attemptedOffsets.push(options.offset);
          yield* Deferred.await(resume);

          return yield* available ? source.readNext(id, options) : Effect.fail(disconnected);
        }),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const initial = yield* put(1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      const confirmed = yield* first(entry);
      yield* Deferred.succeed(resume, undefined);
      let offline = yield* Queue.take(commits);

      // Skip the commits of the entry's open and catch-up.
      while (offline.cause !== "offline") offline = yield* Queue.take(commits);

      expect(offline).toMatchObject({ cause: "offline", changed: [] });
      expect(yield* engine.status).toMatchObject({ online: false, lastFailure: undefined });
      expect(yield* first(entry)).toBe(confirmed);

      const write = Sync.mutation({
        name: "offline-write",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 2 }),
        send: (_args, { txid }) =>
          Effect.map(put(2, txid), (appended) => Frontier.token(Items.address(params), appended)),
      });

      const caller = yield* engine.mutate(write, {}).pipe(Effect.forkChild);
      const sent = yield* waitStatus(engine, (status) => status.pending[0]?.state === "sent");
      expect(sent.online).toBe(false);
      expect(yield* first(entry)).toMatchObject({ pending: true, rows: [{ id: "i1", total: 2 }] });

      available = true;
      yield* TestClock.adjust(50);
      yield* Fiber.join(caller);
      expect(yield* Queue.take(commits)).toMatchObject({ cause: expect.stringMatching(/^apply /) });
      expect(yield* Queue.take(commits)).toMatchObject({
        cause: expect.stringMatching(/^accepted /),
      });
      expect(yield* Queue.take(commits)).toMatchObject({ cause: "online", changed: [] });
      expect(yield* Queue.take(commits)).toMatchObject({ cause: "server" });
      expect(yield* engine.status).toMatchObject({ online: true, pending: [] });
      expect(yield* first(entry)).toMatchObject({ pending: false, rows: [{ id: "i1", total: 2 }] });
      expect(attemptedOffsets.slice(0, 2)).toEqual([initial.offset, initial.offset]);
    }).pipe(
      Effect.provide(
        instrumented({ streams, retry: { follow: Schedule.spaced(50) } }, commits).pipe(
          Layer.provideMerge(wire),
        ),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a retryable head fault ends the follower when its schedule is exhausted", () =>
  Effect.gen(function* () {
    let attempts = 0;
    const commits = yield* Queue.unbounded<CommitDiagnostics>();

    const wire = failingReader(() => ({
      head: () =>
        Effect.gen(function* () {
          attempts++;

          return yield* disconnected;
        }),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      expect(yield* Queue.take(commits)).toMatchObject({ cause: "offline", changed: [] });
      expect(yield* engine.status).toMatchObject({ online: false, lastFailure: undefined });
      yield* TestClock.adjust(50);
      const failure = yield* Effect.flip(Stream.runHead(entry.results));
      expect(attempts).toBe(2);
      expect(failure).toBeInstanceOf(SyncStreamFault);
      expect(failure).toMatchObject({ stream: Items.address(params).id, reason: disconnected });

      // The schedule ran out on a fault that can succeed later.
      expect(failure.isRetryable).toBe(true);
      expect(yield* engine.status).toMatchObject({
        online: false,
        lastFailure: { error: failure },
      });
    }).pipe(
      Effect.provide(
        instrumented(
          { streams, retry: { follow: Schedule.max([Schedule.spaced(50), Schedule.recurs(1)]) } },
          commits,
        ).pipe(Layer.provideMerge(wire)),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a follower defect kills its pending writes and results, and the next acquire opens a new replica", () =>
  Effect.gen(function* () {
    const kill = yield* Deferred.make<void>();
    const logged: unknown[] = [];
    let killed = false;

    // The first long poll dies once released. Later followers read the stream as usual.
    const wire = failingReader((source) => ({
      readNext: (id, options) =>
        killed
          ? source.readNext(id, options)
          : Effect.andThen(
              Deferred.await(kill),
              Effect.suspend(() => {
                killed = true;

                return Effect.die(new Error("follower gone"));
              }),
            ),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const id = Items.address(params).id;
      const held = yield* engine.entry(all, params);
      yield* first(held);

      // The answer names an offset that the replica has not reached, so the write stays pending.
      const write = Sync.mutation({
        name: "lost-write",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 2 }),
        send: () => Effect.succeed({ stream: id, offset: "9999999999999999" }),
      });

      const caller = yield* engine.mutate(write, {}).pipe(Effect.forkChild);
      yield* waitStatus(engine, (status) => status.pending[0]?.state === "sent");
      yield* Deferred.succeed(kill, undefined);

      // A defect stays a defect. It is logged and not recorded in lastFailure.
      const exit = yield* Fiber.await(caller);
      const defect = Exit.isFailure(exit) && Cause.hasDies(exit.cause) && Cause.squash(exit.cause);
      expect(defect).toEqual(new Error("follower gone"));
      const results = yield* Effect.exit(Stream.runLast(held.results));
      expect(Exit.isFailure(results) && Cause.squash(results.cause)).toBe(defect);
      expect(logged).toEqual([`Sync follower for ${id} died`]);
      expect(yield* engine.status).toMatchObject({
        online: false,
        pending: [],
        lastFailure: undefined,
      });

      // The failed handle is still held. A new acquire replaces the dead replica.
      const fresh = yield* engine.entry(all, params);
      expect(fresh.key).not.toBe(held.key);
      expect(yield* first(fresh)).toMatchObject({ rows: [{ id: "i1", total: 1 }], pending: false });
      yield* put(3);
      expect(yield* first(fresh, (result) => result.rows[0]?.total === 3)).toMatchObject({
        rows: [{ id: "i1", total: 3 }],
      });
      expect(yield* engine.status).toMatchObject({
        online: true,
        streams: [{ id, caughtUp: true }],
      });
    }).pipe(
      Effect.provide(Sync.layer({ streams }).pipe(Layer.provideMerge(wire))),
      Effect.provideService(Logger.CurrentLoggers, new Set([collect(logged)])),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a typed follower failure reaches results and mutate as SyncStreamFault", () =>
  Effect.gen(function* () {
    const kill = yield* Deferred.make<void>();
    const id = Items.address(params).id;

    const wire = failingReader(() => ({
      readNext: () => Effect.andThen(Deferred.await(kill), Effect.fail(new StreamNotFound({ id }))),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const held = yield* engine.entry(all, params);
      yield* first(held);

      const write = Sync.mutation({
        name: "missing-write",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 2 }),
        send: () => Effect.succeed({ stream: id, offset: "9999999999999999" }),
      });

      const caller = yield* engine.mutate(write, {}).pipe(Effect.forkChild);
      yield* waitStatus(engine, (status) => status.pending[0]?.state === "sent");
      yield* Deferred.succeed(kill, undefined);

      const failure = yield* Effect.flip(Fiber.join(caller));
      expect(failure).toBeInstanceOf(SyncStreamFault);
      expect(failure).toMatchObject({ stream: id, reason: new StreamNotFound({ id }) });
      expect(Schema.is(SyncStreamFault)(failure) && failure.isRetryable).toBe(false);
      expect(yield* Effect.flip(Stream.runLast(held.results))).toBe(failure);

      // One record for the transition that failed the write and the entry.
      const { lastFailure } = yield* engine.status;
      expect(lastFailure).toMatchObject({ error: failure, query: undefined });
    }).pipe(Effect.provide(Sync.layer({ streams }).pipe(Layer.provideMerge(wire))));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("OffsetGone starts a follower again once, and the same trim point ends it with SyncStreamFault", () =>
  Effect.gen(function* () {
    const kill = yield* Deferred.make<void>();
    const id = Items.address(params).id;
    const earliest = Offset.make("0000000000000009_0000000000000000");
    let failed = 0;

    const wire = failingReader(() => ({
      readNext: (_id, { offset }) =>
        Effect.andThen(
          Deferred.await(kill),
          Effect.suspend(() => {
            failed += 1;

            return Offset.is(offset)
              ? Effect.fail(new OffsetGone({ id, offset, earliest }))
              : Effect.die("the follower already has an offset");
          }),
        ),
    }));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const held = yield* engine.entry(all, params);
      yield* first(held);
      yield* Deferred.succeed(kill, undefined);

      const failure = yield* Effect.flip(Stream.runLast(held.results));
      expect(failure).toBeInstanceOf(SyncStreamFault);
      expect(failure).toMatchObject({ stream: id, reason: { _tag: "OffsetGone", earliest } });
      expect(Schema.is(SyncStreamFault)(failure) && failure.isRetryable).toBe(false);

      // Longer than any retry delay. The first answer started the follower again from "-1".
      yield* TestClock.adjust("10 minutes");
      expect(failed).toBe(2);
      expect((yield* engine.status).lastFailure?.error).toBe(failure);
    }).pipe(Effect.provide(Sync.layer({ streams }).pipe(Layer.provideMerge(wire))));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a refresh reuses unchanged rows and publishes new rows after a row change", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const id = Items.address(params).id;
      yield* put(1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      const initial = yield* first(entry);

      // An identical server row moves only the offset.
      const echoed = yield* put(1);
      const offsetsOnly = yield* first(entry, (result) => result.offsets[id] === echoed.offset);
      expect(offsetsOnly.rows).toBe(initial.rows);

      // An identical optimistic row changes only pending.
      const gate = yield* Deferred.make<void>();

      const same = Sync.mutation({
        name: "same-row",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 1 }),
        send: (_args, { txid }) =>
          Effect.andThen(Deferred.await(gate), put(1, txid)).pipe(
            Effect.map((appended) => Frontier.token(Items.address(params), appended)),
          ),
      });

      const caller = yield* engine.mutate(same, {}).pipe(Effect.forkChild);
      const pendingOnly = yield* first(entry, (result) => result.pending);
      expect(pendingOnly.rows).toBe(initial.rows);
      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(caller);

      // A changed row publishes a new array and leaves the earlier one intact.
      yield* put(2);
      const changed = yield* first(entry, (result) => result.rows[0]?.total === 2);
      expect(changed.rows).not.toBe(initial.rows);
      expect(initial.rows).toEqual([{ id: "i1", total: 1 }]);
    }),
  ));

test("strict decode failure ends its follower and entries and is reported in status", () =>
  withMemory(
    Effect.gen(function* () {
      const state = yield* Items;
      yield* state.at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const address = StreamAddress.json(Items.address(params).id, { schema: Schema.Unknown });
      yield* Streams.append(address, [
        { type: "foreign", key: "1", value: { id: "1" }, headers: { operation: "upsert" } },
      ]).pipe(Effect.provideService(StreamsWriter, state.wire));

      const failure = yield* Effect.flip(Stream.runLast(entry.results));
      expect(failure).toBeInstanceOf(SyncStreamFault);
      expect(Schema.is(DecodeFault)(Schema.is(SyncStreamFault)(failure) && failure.reason)).toBe(
        true,
      );
      expect(yield* engine.status).toMatchObject({
        online: false,
        lastFailure: { error: failure },
      });
    }),
  ));

for (const responseFirst of [false, true]) {
  test(`Txid matches input headers with the ${responseFirst ? "answer" : "row"} first`, () =>
    withMemory(
      Effect.gen(function* () {
        yield* (yield* Items).at(params).create();
        const engine = yield* Sync.Engine;
        const entry = yield* engine.entry(all, params);
        yield* first(entry);
        const control = yield* Deferred.make<Sync.Confirmation>();

        const mutate = Sync.mutation({
          name: "txid",
          error: Schema.Never,
          optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 4 }),
          send: () => Deferred.await(control),
        });

        const caller = yield* engine.mutate(mutate, {}).pipe(Effect.forkChild);
        yield* waitStatus(engine, (s) => s.pending.length === 1);
        const confirmation = Sync.Txid.make({ txid: "server-id" });

        if (responseFirst) {
          yield* Deferred.succeed(control, confirmation);
          yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
        }

        const added = yield* put(4, confirmation.txid);
        const id = Items.address(params).id;
        yield* first(entry, (result) => result.offsets[id] === added.offset);

        if (!responseFirst) {
          expect((yield* engine.status).pending[0]?.state).toBe("sending");
          yield* Deferred.succeed(control, confirmation);
        }

        yield* Fiber.join(caller);
        expect(yield* first(entry)).toMatchObject({
          rows: [{ id: "i1", total: 4 }],
          pending: false,
        });
      }),
    ));
}

test("a send defect is a defect on mutate and a send that interrupts itself is MutationOutcomeUnknown", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const defect = new Error("send defect");

      const failing = (send: Effect.Effect<never>) =>
        Sync.mutation({
          name: "failed-send",
          error: Schema.Never,
          optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 4 }),
          send: () => send,
        });

      const died = yield* Effect.exit(engine.mutate(failing(Effect.die(defect)), {}));
      expect(Exit.isFailure(died) && Cause.hasDies(died.cause)).toBe(true);
      expect(Exit.isFailure(died) && Cause.squash(died.cause)).toBe(defect);
      expect(yield* first(entry)).toMatchObject({ rows: [], pending: false });
      expect(yield* engine.status).toMatchObject({ pending: [], lastFailure: undefined });

      // The engine is open, so the interrupt came from `send` itself. The write may have
      // reached the server.
      const interrupted = yield* Effect.flip(engine.mutate(failing(Effect.interrupt), {}));
      expect(interrupted).toBeInstanceOf(MutationOutcomeUnknown);
      expect(interrupted).toMatchObject({ mutation: "failed-send", attempts: 1 });
      expect(yield* first(entry)).toMatchObject({ rows: [], pending: false });
      const status = yield* engine.status;
      expect(status.pending).toEqual([]);
      expect(status.lastFailure?.error).toBe(interrupted);
    }),
  ));

test("a token that a written replica can never know is a defect and reverts its rows", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      // Items declares no Frontier.collection, so only its own stream's offsets reach it.
      const foreign = Sync.mutation({
        name: "foreign-token",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 4 }),
        send: () => Effect.succeed({ stream: "events/a", offset: "0000000000000001" }),
      });

      const exit = yield* Effect.exit(engine.mutate(foreign, {}));
      const defect = Exit.isFailure(exit) && Cause.hasDies(exit.cause) && Cause.squash(exit.cause);
      expect(defect).toBeInstanceOf(Error);
      expect(String(defect)).toContain("events/a");
      expect(String(defect)).toContain(`State ${Items.key} declares no Frontier.collection`);
      expect(yield* first(entry)).toMatchObject({ rows: [], pending: false });
      expect(yield* engine.status).toMatchObject({ pending: [], lastFailure: undefined });

      // A Txid beside the foreign token is not a defect, but every confirmation must be reached
      // on one of the transaction's replicas. Nothing reaches the foreign token, so the
      // mutation waits for its Txid and the token, and ends after confirmTimeout.
      const gate = yield* Deferred.make<void>();

      const either = Sync.mutation({
        name: "foreign-token-or-txid",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 5 }),
        send: (_args, { txid }) =>
          Effect.andThen(Deferred.await(gate), put(5, txid)).pipe(
            Effect.as([
              { stream: "events/a", offset: "0000000000000001" },
              Sync.Txid.make({ txid }),
            ]),
          ),
      });

      const caller = yield* engine.mutate(either, {}).pipe(Effect.flip, Effect.forkChild);
      yield* first(entry, (result) => result.pending);
      const offset = (yield* engine.status).streams[0]?.offset;
      yield* Deferred.succeed(gate, undefined);
      // The answer is in and the change with the Txid has arrived.
      yield* waitStatus(
        engine,
        (status) => status.pending[0]?.state === "sent" && status.streams[0]?.offset !== offset,
      );
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "i1", total: 5 }], pending: true });
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* TestClock.adjust("30 seconds");
      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({
        mutation: "foreign-token-or-txid",
        streams: [Items.address(params).id],
      });
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "i1", total: 5 }], pending: false });
    }),
  ));

class Labels extends Streamsy.state<Labels>()("SyncTest/Labels", "labels/:library", {
  params: { library: Schema.String },
  collections: {
    label: { schema: Schema.Struct({ id: Schema.String, title: Schema.String }), key: "id" },
  },
}) {}

test("a query joins two State streams and separates routing and view arguments", () =>
  Effect.runPromise(
    Effect.gen(function* () {
      const labels = yield* Labels;
      const itemState = yield* Items;
      const engine = yield* Sync.Engine;
      const library = { library: "main" };
      const labelAddress = Labels.address(library);
      yield* labels.at(library).create();
      yield* itemState.at(params).create();
      const added = yield* put(4);

      const joined = Sync.query({
        name: "joined",
        args: { ...Items.paramCodecs, ...Labels.paramCodecs, minimum: Schema.Finite },
        view: ({ minimum }) =>
          items
            .where((item) => item.total.gte(minimum))
            .join(View.from(Labels, "label"), {
              as: "label",
              on: (item, label) => item.id.eq(label.id),
            }),
      });

      const entry = yield* engine.entry(joined, { ...params, ...library, minimum: 3 });
      expect(yield* first(entry)).toEqual({
        rows: [],
        pending: false,
        offsets: { [Items.address(params).id]: added.offset, [labelAddress.id]: ZERO_OFFSET },
      });

      const labeled = yield* labels
        .at(library)
        .append(
          DurableState.changes(labelAddress, [
            DurableState.upsert("label", { id: "i1", title: "Inventory" }),
          ]),
        );

      const result = yield* first(
        entry,
        (value) => value.offsets[labelAddress.id] === labeled.offset,
      );

      expect(result.rows).toEqual([
        { id: "i1", total: 4, label: { id: "i1", title: "Inventory" } },
      ]);
    }).pipe(
      Effect.scoped,
      Effect.provide(Sync.layerMemory({ streams: Streamsy.group(Items, Labels) })),
    ),
  ));

test("an optimistic that throws on its first run fails mutate and sends nothing", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      const before = yield* first(entry);
      const boom = new Error("boom");
      let sent = 0;

      // Each case: the optimistic function, and a check of the cause that `mutate` fails with.
      const cases = [
        [
          "throws",
          () => {
            throw boom;
          },
          (cause: Cause.Cause<Sync.MutateError>) =>
            expect([Cause.hasDies(cause), Cause.squash(cause)]).toEqual([true, boom]),
        ],
        [
          "bad-params",
          (tx: Sync.Tx) => tx.at(Items, { workspace: "a/b" }).item.upsert({ id: "x", total: 1 }),
          (cause: Cause.Cause<Sync.MutateError>) => {
            expect(Cause.hasDies(cause)).toBe(false);
            expect(Cause.squash(cause)).toBeInstanceOf(InvalidStreamParams);
            expect(Cause.squash(cause)).toMatchObject({ parameter: "workspace" });
          },
        ],
        [
          // A State missing from Sync.layer is a defect that names the State and Sync.layer.
          "missing-state",
          (tx: Sync.Tx) => tx.at(Labels, { library: "l" }).label.upsert({ id: "x", title: "x" }),
          (cause: Cause.Cause<Sync.MutateError>) => {
            expect(Cause.hasDies(cause)).toBe(true);
            expect(Cause.squash(cause)).toBeInstanceOf(RangeError);
            expect(String(Cause.squash(cause))).toContain(
              `State ${Labels.key} is missing from Sync.layer`,
            );
          },
        ],
      ] as const;

      for (const [name, optimistic, check] of cases) {
        const mutation = Sync.mutation({
          name,
          error: Schema.Never,
          optimistic,
          send: () =>
            Effect.sync(() => {
              sent += 1;
            }),
        });

        const exit = yield* Effect.exit(engine.mutate(mutation, {}));
        expect(Exit.isFailure(exit)).toBe(true);

        if (Exit.isFailure(exit)) check(exit.cause);

        expect(yield* engine.status).toMatchObject({ pending: [], lastFailure: undefined });
        expect(Option.getOrThrow(yield* entry.current)).toBe(before);
      }

      expect(sent).toBe(0);
      expect((yield* engine.status).streams).toEqual([
        expect.objectContaining({ id: Items.address(params).id }),
      ]);
    }),
  ));

test("an optimistic that throws in replays contributes no writes and logs once", () =>
  Effect.gen(function* () {
    const reported: Array<Parameters<NonNullable<Instrumentation["onOptimisticFailure"]>>[0]> = [];
    const logged: unknown[] = [];

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);

      const {
        service: engine,
        start,
        settled,
      } = yield* makeEngine(
        { streams },
        { onOptimisticFailure: (event) => reported.push(event) },
        true,
      );

      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const boom = new Error("boom");
      const gate = yield* Deferred.make<void>();

      // The first run reads total 1 and writes. Each later server batch replays it, and it throws.
      const fragile = Sync.mutation({
        name: "fragile",
        error: Schema.Never,
        optimistic: (tx) => {
          const rows = tx.at(Items, params).item;

          if ((rows.get("i1")?.total ?? 0) > 1) throw boom;

          rows.upsert({ id: "i2", total: 9 });
        },
        send: () => Deferred.await(gate),
      });

      const started = yield* start(fragile, {});
      expect((yield* first(entry, (result) => result.pending)).rows).toHaveLength(2);

      for (const total of [2, 3, 4]) {
        yield* put(total);
        yield* settled;
        expect(Option.getOrThrow(yield* entry.current)).toMatchObject({
          rows: [{ id: "i1", total }],
          pending: false,
        });
      }

      expect(reported).toEqual([{ txid: started.txid, mutation: "fragile", cause: boom }]);
      expect(logged).toEqual([
        `Optimistic update for mutation fragile (txid ${started.txid}) threw in a replay`,
      ]);
      expect((yield* engine.status).lastFailure).toBeUndefined();
      expect((yield* engine.status).pending).toMatchObject([{ txid: started.txid }]);

      yield* Deferred.succeed(gate, undefined);
      yield* started.settled;
    }).pipe(
      Effect.provide(MemoryStorage.layer(streams)),
      Effect.provideService(Logger.CurrentLoggers, new Set([collect(logged)])),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("entry dies for a State missing from Sync.layer", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;

      const labels = Sync.query({
        name: "labels",
        args: Labels.paramCodecs,
        view: View.from(Labels, "label"),
      });

      const exit = yield* Effect.exit(engine.entry(labels, { library: "l" }));
      const defect = Exit.isFailure(exit) && Cause.hasDies(exit.cause) && Cause.squash(exit.cause);
      expect(defect).toBeInstanceOf(RangeError);
      expect(String(defect)).toContain(`State ${Labels.key} is missing from Sync.layer`);
      expect((yield* engine.status).streams).toEqual([]);
    }),
  ));
