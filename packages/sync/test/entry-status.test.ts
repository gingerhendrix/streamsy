/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import {
  DurableState,
  MemoryStorage,
  StreamNotFound,
  Streamsy,
  TransportFault,
} from "@streamsy/core";
import { View } from "@streamsy/views";
import {
  Array,
  Deferred,
  Effect,
  Equal,
  Fiber,
  Option,
  Layer,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { QueryInternals } from "../src/query.ts";
import { Sync, SyncStreamFault } from "../src/testing.ts";
import { inScope } from "./support/scope.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncEntryStatus/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Labels extends Streamsy.state<Labels>()("SyncEntryStatus/Labels", "labels/:workspace", {
  params: { workspace: Schema.String },
  collections: { label: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items, Labels);

const params = { workspace: "a" };

const items = Sync.query({
  name: "items",
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
});

const labels = Sync.query({
  name: "labels",
  args: Labels.paramCodecs,
  view: View.from(Labels, "label"),
});

const put = Effect.fn("SyncEntryStatus.put")(function* (total: number) {
  const state = yield* Items;

  return yield* state
    .at(params)
    .append(
      DurableState.changes(Items.address(params), [
        DurableState.upsert("item", { id: "i1", total }),
      ]),
    );
});

const first = <A>(entry: Sync.EntryHandle<A>) => Stream.runHead(entry.results);

const withMemory = <A, E>(
  program: Effect.Effect<A, E, Items | Labels | Sync.Engine | Sync.MemoryHost | Scope.Scope>,
  options: Omit<Sync.Options<typeof streams>, "streams"> = {},
) =>
  program.pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(Sync.layerMemory({ streams, ...options }), TestClock.layer())),
    Effect.runPromise,
  );

const waitStatus = (engine: Sync.Engine["Service"], checks: (status: Sync.Status) => boolean) =>
  Effect.gen(function* () {
    let status = yield* engine.status;

    while (!checks(status)) {
      yield* Effect.yieldNow;
      status = yield* engine.status;
    }

    return status;
  });

test("two scopes on one entry share its circuit, and it closes one linger after the second", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      let opens = 0;
      let closes = 0;
      const internals = items[QueryInternals];

      const tracked: typeof items = {
        ...items,
        [QueryInternals]: {
          ...internals,
          open: (...args) =>
            Effect.sync(() => {
              opens += 1;
            }).pipe(
              Effect.andThen(internals.open(...args)),
              Effect.map((circuit) => ({
                ...circuit,
                close: Effect.sync(() => {
                  closes += 1;
                }).pipe(Effect.andThen(circuit.close)),
              })),
            ),
        },
      };

      const [one, closeOne] = yield* inScope(engine.entry(tracked, params));
      const [two, closeTwo] = yield* inScope(engine.entry(tracked, params));
      yield* first(one);
      expect(two.key).toBe(one.key);
      expect(opens).toBe(1);

      // The first scope closes. The second still holds the entry, past any linger.
      yield* closeOne;
      yield* TestClock.adjust(500);
      yield* Sync.settled;
      expect(closes).toBe(0);
      expect((yield* engine.status).streams).toHaveLength(1);

      yield* closeTwo;
      yield* TestClock.adjust(99);
      yield* Sync.settled;
      expect(closes).toBe(0);

      yield* TestClock.adjust(1);
      yield* Sync.settled;
      expect([opens, closes]).toEqual([1, 1]);
      expect((yield* engine.status).streams).toEqual([]);
      expect(yield* Stream.runHead(one.results)).toEqual(yield* Stream.runHead(two.results));
    }),
    { linger: 100 },
  ));

test("watch holds its entry for the stream's scope", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put(1);
      const engine = yield* Sync.Engine;
      const result = yield* Stream.runHead(engine.watch(items, params));
      expect(Option.getOrThrow(result).rows).toEqual([{ id: "i1", total: 1 }]);

      // The stream ended, so its scope released the entry, and with no linger the entry and its
      // replica close.
      yield* waitStatus(engine, (status) => status.streams.length === 0);
    }),
  ));

test("statusChanges misses no commit: its last element is the status after 50 transitions", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      yield* engine.entry(items, params);
      yield* Sync.settled;
      const seen: Sync.Status[] = [];

      // Start the transitions and the subscription together.
      const writes = yield* Effect.forEach(Array.range(1, 50), (total) => put(total), {
        discard: true,
      }).pipe(Effect.forkChild);

      const subscriber = yield* engine.statusChanges.pipe(
        Stream.runForEach((status) => Effect.sync(() => void seen.push(status))),
        Effect.forkChild,
      );

      yield* Fiber.join(writes);
      yield* Sync.settled;

      const last = yield* put(51);
      yield* Sync.settled;
      yield* waitStatus(engine, () => seen.at(-1)?.streams[0]?.offset === last.offset);

      expect(seen.at(-1)).toBe(yield* engine.status);

      // Each element differs from the one before it.
      for (let i = 1; i < seen.length; i++) expect(Equal.equals(seen[i - 1], seen[i])).toBe(false);

      yield* Fiber.interrupt(subscriber);
    }),
  ));

test("statusChanges starts with the current status", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      yield* engine.entry(items, params);
      yield* Sync.settled;

      const head = yield* Stream.runHead(engine.statusChanges);
      expect(Option.getOrThrow(head)).toBe(yield* engine.status);
    }),
  ));

const disconnected = new TransportFault({
  operation: "read",
  reason: "request",
  message: "offline",
});

test("one stream offline and one online: Status.online is false and the streams differ", () =>
  Effect.gen(function* () {
    // The Labels long poll fails. Items reads as usual.
    const wire = Layer.effect(
      Labels,
      Effect.map(Labels, (state) => ({
        ...state,
        wire: { ...state.wire, readNext: () => Effect.fail(disconnected) },
      })),
    ).pipe(Layer.provideMerge(MemoryStorage.layer(streams)));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* (yield* Labels).at(params).create();
      const engine = yield* Sync.Engine;
      yield* engine.entry(items, params);
      yield* engine.entry(labels, params);

      const status = yield* waitStatus(engine, (s) =>
        Array.some(s.streams, (stream) => !stream.online),
      );

      expect(status.online).toBe(false);
      expect(
        Array.map(status.streams, ({ id, online, failure }) => ({ id, online, failure })),
      ).toEqual([
        { id: Items.address(params).id, online: true, failure: undefined },
        { id: Labels.address(params).id, online: false, failure: undefined },
      ]);
    }).pipe(
      Effect.provide(
        Sync.layer({ streams, retry: { follow: Schedule.spaced(50) } }).pipe(
          Layer.provideMerge(wire),
        ),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a follower that ends with an error sets StreamStatus.failure", () =>
  Effect.gen(function* () {
    const id = Items.address(params).id;
    const kill = yield* Deferred.make<void>();

    const wire = Layer.effect(
      Items,
      Effect.map(Items, (state) => ({
        ...state,
        wire: {
          ...state.wire,
          readNext: () =>
            Effect.andThen(Deferred.await(kill), Effect.fail(new StreamNotFound({ id }))),
        },
      })),
    ).pipe(Layer.provideMerge(MemoryStorage.layer(streams)));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(items, params);
      yield* first(entry);
      yield* Deferred.succeed(kill, undefined);

      const failure = yield* Effect.flip(Stream.runLast(entry.results));
      expect(failure).toBeInstanceOf(SyncStreamFault);

      const status = yield* engine.status;
      expect(status.streams).toMatchObject([{ id, failure }]);
      expect(status.lastFailure?.error).toBe(failure);
    }).pipe(Effect.provide(Sync.layer({ streams }).pipe(Layer.provideMerge(wire))));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("two reads of engine.status between commits are equal, and a pending write has startedAt", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      yield* engine.entry(items, params);
      yield* Sync.settled;
      yield* TestClock.adjust(1_000);
      const gate = yield* Deferred.make<void>();

      const hold = Sync.mutation({
        name: "hold",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 1 }),
        send: () => Deferred.await(gate),
      });

      const caller = yield* engine.mutate(hold, {}).pipe(Effect.forkChild);
      const before = yield* waitStatus(engine, (s) => s.pending.length === 1);
      expect(before.pending).toEqual([
        {
          txid: before.pending[0]?.txid,
          mutation: "hold",
          state: "sending",
          startedAt: 1_000,
          sentAt: undefined,
        },
      ]);

      // Time passes with no commit.
      yield* TestClock.adjust(5_000);
      const after = yield* engine.status;
      expect(Equal.equals(before, after)).toBe(true);

      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(caller);
      expect((yield* engine.status).pending).toEqual([]);
    }),
  ));
