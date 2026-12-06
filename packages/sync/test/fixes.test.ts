/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import { DurableState, MemoryStorage, Offset, Streamsy } from "@streamsy/core";
import { View, ViewDataFault } from "@streamsy/views";
import { Cause, Deferred, Effect, Exit, Fiber, Layer, Option, Schema, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { type Instrumentation, makeEngine, type TransitionStat } from "../src/engine.ts";
import type { Replica } from "../src/replica.ts";
import { Table } from "../src/table.ts";
import { Sync } from "../src/testing.ts";
import { inScope } from "./support/scope.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncFixes/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

class Counters extends Streamsy.state<Counters>()("SyncFixes/Counters", "counters/:workspace", {
  params: { workspace: Schema.String },
  // oxlint-disable-next-line effecttsgo/schema-number -- The test writes non-finite keys on purpose.
  collections: { counter: { schema: Schema.Struct({ n: Schema.Number }), key: "n" } },
}) {}

const streams = Streamsy.group(Items, Counters);

const params = { workspace: "a" };

const id = Items.address(params).id;

const items = View.from(Items, "item");

const all = Sync.query({ name: "all", args: Items.paramCodecs, view: items });

const first = <A>(entry: Sync.EntryHandle<A>) =>
  entry.results.pipe(Stream.runHead, Effect.map(Option.getOrThrow));

const put = Effect.fn("SyncFixes.put")(function* (total: number, txid?: string, key = "i1") {
  const state = yield* Items;
  const options = txid === undefined ? {} : { headers: { txid } };

  return yield* state
    .at(params)
    .append(
      DurableState.changes(Items.address(params), [
        DurableState.upsert("item", { id: key, total }, options),
      ]),
    );
});

const withMemory = <A, E>(
  program: Effect.Effect<A, E, Items | Counters | Sync.Engine | Sync.MemoryHost>,
  options: Omit<Sync.Options<typeof streams>, "streams"> = {},
) =>
  program.pipe(
    Effect.provide(Layer.merge(Sync.layerMemory({ streams, ...options }), TestClock.layer())),
    Effect.runPromise,
  );

/** `makeEngine` on the memory host, with the helpers that stay off the service. */
const withEngine = <A, E>(
  program: (
    made: Effect.Success<ReturnType<typeof makeEngine<typeof streams>>>,
  ) => Effect.Effect<A, E, Items | Counters | Scope.Scope>,
  diagnostics?: Instrumentation,
) =>
  Effect.gen(function* () {
    const made = yield* makeEngine({ streams }, diagnostics, true);

    return yield* program(made);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(MemoryStorage.layer(streams), TestClock.layer())),
    Effect.runPromise,
  );

test("a query whose circuit failed is never reused: a new entry gets a new key and a result", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;
      yield* (yield* Items).at(params).create();
      yield* put(1);

      const requirePositive = View.fn("sync-fixes/require-positive", 1, (total: number) => {
        if (total < 0) throw new TypeError("negative total");

        return total;
      });

      const checked = Sync.query({
        name: "checked",
        args: Items.paramCodecs,
        view: items.select((item) => ({ total: requirePositive(item.total) })),
      });

      const [bad, releaseBad] = yield* inScope(engine.entry(checked, params));
      yield* first(bad);
      yield* put(-1);
      const failure = yield* Effect.flip(Stream.runLast(bad.results));
      expect(failure).toBeInstanceOf(ViewDataFault);

      // The server row is repaired while the failed handle is still held.
      yield* put(5);
      yield* Sync.settled;
      const [again, releaseAgain] = yield* inScope(engine.entry(checked, params));
      expect(again.key).not.toBe(bad.key);
      expect((yield* first(again)).rows).toEqual([{ total: 5 }]);

      // The held handle keeps its failure.
      expect(yield* Effect.flip(Stream.runHead(bad.results))).toBe(failure);

      yield* releaseAgain;
      yield* TestClock.adjust(100);
      yield* Sync.settled;
      expect((yield* engine.status).streams).toHaveLength(1);

      // The failed entry closes with its last holder, with no linger, and frees its replica.
      yield* releaseBad;
      expect((yield* engine.status).streams).toEqual([]);
    }),
    { linger: 100 },
  ));

test("Sync.settled on layerMemory waits for the entry's first result", () =>
  Effect.gen(function* () {
    let none = 0;

    // The review's probe saw no result after settled in 20 of 20 runs.
    for (let i = 0; i < 20; i++)
      yield* Effect.gen(function* () {
        const engine = yield* Sync.Engine;
        yield* (yield* Items).at(params).create();
        yield* put(1);
        const entry = yield* engine.entry(all, params);
        yield* Sync.settled;

        if (Option.isNone(yield* entry.current)) none++;
      }).pipe(
        Effect.scoped,
        Effect.provide(Layer.merge(Sync.layerMemory({ streams }), TestClock.layer())),
      );

    expect(none).toBe(0);
  }).pipe(Effect.runPromise));

test("a replica stops one linger after its last entry is released", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;
      yield* (yield* Items).at(params).create();
      const [entry, release] = yield* inScope(engine.entry(all, params));
      yield* first(entry);
      yield* release;

      yield* TestClock.adjust(99);
      expect((yield* engine.status).streams).toHaveLength(1);

      yield* TestClock.adjust(1);
      yield* Sync.settled;
      expect((yield* engine.status).streams).toEqual([]);
    }),
    { linger: 100 },
  ));

const seenOf = (replica: Replica | undefined) => [...(replica?.seen.keys() ?? [])];

test("seen holds a txid only while a pending transaction can still match it", () =>
  withEngine(({ service: engine, start, inspect, settled }) =>
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const gate = yield* Deferred.make<void>();

      const write = Sync.mutation({
        name: "write",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 2 }),
        send: () => Effect.as(Deferred.await(gate), Sync.Txid.make({ txid: "mine" })),
      });

      const started = yield* start(write, {});

      // No answer yet, so any txid might be the one the answer names.
      yield* put(1, "before-answer", "other");
      yield* settled;
      expect(seenOf(inspect(id))).toEqual(["before-answer"]);

      // The answer names "mine", so the engine forgets the other txid.
      yield* Deferred.succeed(gate, undefined);
      yield* Effect.yieldNow;
      yield* settled;
      expect((yield* engine.status).pending).toMatchObject([{ state: "sent" }]);
      expect(seenOf(inspect(id))).toEqual([]);

      // Every pending transaction has its answer, so an unrelated txid is not recorded.
      yield* put(1, "unrelated", "other");
      yield* settled;
      expect(seenOf(inspect(id))).toEqual([]);

      yield* put(2, "mine");
      yield* started.settled;
      yield* settled;
      expect((yield* engine.status).pending).toEqual([]);
      expect(seenOf(inspect(id))).toEqual([]);
    }),
  ));

const upsertEvent = (row: typeof Item.Type): DurableState.UpsertEvent<typeof Item.Type> => ({
  type: "item",
  key: row.id,
  value: row,
  headers: { operation: "upsert" },
});

test("Table.apply: a snapshot-end without a snapshot-start and an unknown control change no rows", () => {
  const table = new Table(Items);
  const row = { id: "i1", total: 1 };

  table.apply([upsertEvent(row)], Offset.make("1"));

  const unknown: DurableState.Control = {
    // SAFETY: A newer server may send a control this package does not know.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Build a control name outside ControlName.
    headers: { control: "compact" as DurableState.Control["headers"]["control"] },
  };

  expect(table.apply([DurableState.snapshotEnd()], Offset.make("2"))).toEqual({
    changes: [],
    cleared: false,
  });
  expect(table.apply([unknown], Offset.make("3"))).toEqual({ changes: [], cleared: false });

  // An unknown control inside a snapshot does not end it.
  table.apply(
    [DurableState.snapshotStart(), upsertEvent({ id: "i2", total: 2 }), unknown],
    Offset.make("4"),
  );
  expect(table.get("item", "i1")).toEqual(row);

  table.apply([DurableState.snapshotEnd()], Offset.make("5"));
  expect(table.get("item", "i1")).toBeUndefined();
  expect(table.get("item", "i2")).toEqual({ id: "i2", total: 2 });
});

test("upsert rejects a non-finite key and update rejects a patch that moves the key", () =>
  withEngine(({ service: engine, start }) =>
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* (yield* Counters).at(params).create();
      yield* put(1);
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const gate = yield* Deferred.make<void>();

      const cases: ReadonlyArray<readonly [string, (tx: Sync.Tx) => void]> = [
        ["nan", (tx) => tx.at(Counters, params).counter.upsert({ n: Number.NaN })],
        ["infinity", (tx) => tx.at(Counters, params).counter.upsert({ n: Infinity })],
        ["move-key", (tx) => tx.at(Items, params).item.update("i1", { id: "i2" })],
        ["drop-key", (tx) => tx.at(Items, params).item.update("i1", { id: undefined })],
      ];

      // The first run throws, so the mutation dies with the TypeError and is not sent.
      for (const [name, optimistic] of cases) {
        const started = yield* start(
          Sync.mutation({
            name,
            error: Schema.Never,
            optimistic,
            send: () => Deferred.await(gate),
          }),
          {},
        );

        const exit = yield* Effect.exit(started.settled);
        expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toBeInstanceOf(TypeError);
        expect(yield* engine.status).toMatchObject({ pending: [], lastFailure: undefined });
      }

      // A finite numeric key, a patch that repeats the key, and an undefined field are allowed.
      const allowed = Sync.mutation({
        name: "allowed",
        error: Schema.Never,
        optimistic: (tx) => {
          tx.at(Counters, params).counter.upsert({ n: 1.5 });
          tx.at(Items, params).item.update("i1", { id: "i1", total: 3 });
        },
        send: () => Deferred.await(gate),
      });

      yield* start(allowed, {});
      expect((yield* engine.status).lastFailure).toBeUndefined();
      expect(Option.getOrThrow(yield* entry.current).rows).toEqual([{ id: "i1", total: 3 }]);

      yield* Deferred.succeed(gate, undefined);
    }),
  ));

test("an optimistic row equal to the server row in another key order writes no input change", () => {
  const stats: TransitionStat[] = [];

  return withEngine(
    ({ service: engine, start }) =>
      Effect.gen(function* () {
        yield* (yield* Items).at(params).create();
        yield* put(1);
        const entry = yield* engine.entry(all, params);
        const before = yield* first(entry);
        const gate = yield* Deferred.make<void>();

        const same = Sync.mutation({
          name: "same",
          error: Schema.Never,
          optimistic: (tx) => tx.at(Items, params).item.upsert({ total: 1, id: "i1" }),
          send: () => Deferred.await(gate),
        });

        const started = yield* start(same, {});
        expect(stats.at(-1)).toMatchObject({ cause: `apply ${started.txid}`, written: 0 });
        expect(Option.getOrThrow(yield* entry.current).rows).toBe(before.rows);

        yield* Deferred.succeed(gate, undefined);
        yield* Fiber.join(yield* Effect.forkChild(started.settled));
      }),
    { onTransition: (stat) => void stats.push(stat) },
  );
});
