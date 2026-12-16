/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import { DurableState, Frontier, MemoryStorage, Streamsy } from "@streamsy/core";
import { View } from "@streamsy/views";
import {
  Array,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Order,
  Schema,
  Scope,
  Stream,
} from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { makeEngine } from "../src/engine.ts";
import { Sync } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SnapshotDrop/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const a = { workspace: "a" };

const b = { workspace: "b" };

const idA = Items.address(a).id;

const idB = Items.address(b).id;

const all = Sync.query({ name: "all", args: Items.paramCodecs, view: View.from(Items, "item") });

class Refused extends Schema.TaggedError<Refused, { readonly brand: unique symbol }>()(
  "SnapshotDropRefused",
  {},
) {}

type Entry = DurableState.Entry<typeof Items.collections>;

const append = Effect.fn("SnapshotDrop.append")(function* (
  params: typeof a,
  entries: readonly [Entry, ...Entry[]],
) {
  return yield* (yield* Items)
    .at(params)
    .append(DurableState.changes(Items.address(params), entries));
});

const row = (id: string, total: number, txid?: string) =>
  DurableState.upsert("item", { id, total }, txid === undefined ? {} : { headers: { txid } });

/** The messages that a compact stores: the same control order as design section 4.2. */
const stored = (...rows: ReadonlyArray<Entry>): readonly [Entry, ...Entry[]] => [
  DurableState.reset(),
  DurableState.snapshotStart(),
  ...rows,
  DurableState.snapshotEnd(),
];

type Made = Effect.Success<ReturnType<typeof makeEngine<typeof streams>>>;

/** Streams a and b hold one row each, `a1` and `b1`. */
const withEngine = <A, E>(
  program: (made: Made) => Effect.Effect<A, E, Items | Scope.Scope>,
): Promise<A> =>
  Effect.gen(function* () {
    for (const params of [a, b]) yield* (yield* Items).at(params).create();

    yield* append(a, [row("a1", 1)]);
    yield* append(b, [row("b1", 1)]);

    return yield* program(yield* makeEngine({ streams }, undefined, true));
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(MemoryStorage.layer(streams), TestClock.layer())),
    Effect.runPromise,
  );

/** The entry's rows as `id=total`, and its pending flag. */
const shown = (
  entry: Sync.EntryHandle<ReadonlyArray<{ readonly id: string; readonly total: number }>>,
) =>
  Effect.map(entry.current, (current) => {
    const { rows, pending } = Option.getOrThrow(current);

    return {
      rows: Array.sort(
        Array.map(rows, ({ id, total }) => `${id}=${total}`),
        Order.String,
      ),
      pending,
    };
  });

const waitPending = (engine: Made["service"], state: Sync.PendingStatus["state"]) =>
  engine.statusChanges.pipe(
    Stream.filter((status) => status.pending[0]?.state === state),
    Stream.runHead,
  );

/** The deadlines of any mutation that still waits pass here. None may have been left behind. */
const expectNothingLeft = (made: Made) =>
  Effect.gen(function* () {
    yield* TestClock.adjust("1 hour");
    yield* made.settled;
    const status = yield* made.service.status;
    expect(status.pending).toEqual([]);
    expect(status.lastFailure).toBeUndefined();

    for (const id of [idA, idB]) expect(made.inspect(id)?.overlay.size ?? 0).toBe(0);
  });

const accepted = Sync.mutation({
  name: "accepted",
  error: Refused,
  // It writes without a read.
  optimistic: (tx) => tx.at(Items, a).item.upsert({ id: "x", total: 9 }),
  send: (_args, { txid }) => Effect.succeed(Sync.Txid.make({ txid })),
});

test("an accepted mutation succeeds at once when a stored snapshot arrives, and leaves no deadline", () =>
  withEngine((made) =>
    Effect.gen(function* () {
      const engine = made.service;
      const entry = yield* engine.entry(all, a);
      yield* made.settled;
      const caller = yield* Effect.forkChild(engine.mutate(accepted, {}));
      yield* waitPending(engine, "sent");
      expect(yield* shown(entry)).toEqual({ rows: ["a1=1", "x=9"], pending: true });

      yield* append(a, stored(row("a1", 5)));
      // The clock does not move, so a mutation that waited for its deadline would hang here.
      yield* Fiber.join(caller);
      expect(yield* shown(entry)).toEqual({ rows: ["a1=5"], pending: false });
      yield* expectNothingLeft(made);
    }),
  ));

test("a snapshot without a reset drops the optimistic writes when it ends, not when it opens", () =>
  withEngine((made) =>
    Effect.gen(function* () {
      const engine = made.service;
      const entry = yield* engine.entry(all, a);
      yield* made.settled;
      const caller = yield* Effect.forkChild(engine.mutate(accepted, {}));
      yield* waitPending(engine, "sent");

      yield* append(a, [DurableState.snapshotStart()]);
      yield* append(a, [row("a2", 2)]);
      yield* made.settled;
      expect(yield* shown(entry)).toEqual({ rows: ["a1=1", "a2=2", "x=9"], pending: true });
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* append(a, [DurableState.snapshotEnd()]);
      yield* Fiber.join(caller);
      expect(yield* shown(entry)).toEqual({ rows: ["a2=2"], pending: false });

      // A snapshot-end with no open snapshot changes nothing.
      const again = yield* Effect.forkChild(engine.mutate(accepted, {}));
      yield* waitPending(engine, "sent");
      yield* append(a, [DurableState.snapshotEnd()]);
      yield* made.settled;
      expect(yield* shown(entry)).toEqual({ rows: ["a2=2", "x=9"], pending: true });

      yield* append(a, [DurableState.reset()]);
      yield* Fiber.join(again);
      expect(yield* shown(entry)).toEqual({ rows: [], pending: false });
      yield* expectNothingLeft(made);
    }),
  ));

for (const refuse of [false, true])
  test(`a mutation in flight at a snapshot loses its rows and ${refuse ? "fails with the refusal" : "succeeds with the answer"}`, () =>
    withEngine((made) =>
      Effect.gen(function* () {
        const engine = made.service;
        const entry = yield* engine.entry(all, a);
        yield* made.settled;
        const gate = yield* Deferred.make<void, Refused>();

        const caller = yield* Effect.forkChild(
          engine.mutate(
            Sync.mutation({
              name: "in-flight",
              error: Refused,
              optimistic: (tx) => tx.at(Items, a).item.upsert({ id: "x", total: 9 }),
              // No change carries this txid, so only the rule can settle the mutation.
              send: () => Effect.as(Deferred.await(gate), Sync.Txid.make({ txid: "lost" })),
            }),
            {},
          ),
        );

        yield* waitPending(engine, "sending");
        expect(yield* shown(entry)).toEqual({ rows: ["a1=1", "x=9"], pending: true });

        yield* append(a, stored(row("a1", 5)));
        yield* made.settled;
        expect(yield* shown(entry)).toEqual({ rows: ["a1=5"], pending: false });

        // A later change replays the log. The dropped rows do not come back.
        yield* append(a, [row("a2", 2)]);
        yield* made.settled;
        expect(yield* shown(entry)).toEqual({ rows: ["a1=5", "a2=2"], pending: false });
        expect((yield* engine.status).pending).toMatchObject([{ state: "sending" }]);
        expect(caller.pollUnsafe()).toBeUndefined();

        yield* refuse ? Deferred.fail(gate, new Refused()) : Deferred.succeed(gate, undefined);
        expect(yield* Fiber.await(caller)).toEqual(
          refuse ? Exit.fail(new Refused()) : Exit.succeed(undefined),
        );

        // The write was not in the snapshot. It arrives as an ordinary change.
        yield* append(a, [row("x", 9)]);
        yield* made.settled;
        expect(yield* shown(entry)).toEqual({ rows: ["a1=5", "a2=2", "x=9"], pending: false });
        yield* expectNothingLeft(made);
      }),
    ));

for (const answered of [false, true])
  test(`${answered ? "an accepted" : "an in-flight"} mutation over two streams drops its writes on both when one gets a snapshot`, () =>
    withEngine((made) =>
      Effect.gen(function* () {
        const engine = made.service;
        const entryA = yield* engine.entry(all, a);
        const entryB = yield* engine.entry(all, b);
        yield* made.settled;
        const gate = yield* Deferred.make<void>();

        if (answered) yield* Deferred.succeed(gate, undefined);

        const caller = yield* Effect.forkChild(
          engine.mutate(
            Sync.mutation({
              name: "copy",
              error: Schema.Never,
              // It reads a and writes b, so the snapshot of a arrives where it wrote nothing.
              optimistic: (tx) => {
                const source = tx.at(Items, a).item.get("a1");

                if (source !== undefined)
                  tx.at(Items, b).item.upsert({ id: "copy", total: source.total });
              },
              send: (_args, { txid }) => Effect.as(Deferred.await(gate), Sync.Txid.make({ txid })),
            }),
            {},
          ),
        );

        yield* waitPending(engine, answered ? "sent" : "sending");

        // A later mutation on b alone read the row that "copy" wrote. It stays, and replays.
        const laterGate = yield* Deferred.make<void>();

        const later = yield* Effect.forkChild(
          engine.mutate(
            Sync.mutation({
              name: "later",
              error: Schema.Never,
              optimistic: (tx) => {
                const { item } = tx.at(Items, b);
                item.upsert({ id: "count", total: item.list().length });
              },
              send: () => Deferred.await(laterGate),
            }),
            {},
          ),
        );

        yield* engine.statusChanges.pipe(
          Stream.filter((status) => status.pending.length === 2),
          Stream.runHead,
        );
        expect(yield* shown(entryB)).toEqual({
          rows: ["b1=1", "copy=1", "count=2"],
          pending: true,
        });

        // A subscriber of b hears about it, although no batch of b arrives.
        const notified = yield* entryB.results.pipe(
          Stream.filter(({ rows }) => !Array.some(rows, ({ id }) => id === "copy")),
          Stream.runHead,
          Effect.forkChild,
        );

        yield* append(a, stored(row("a1", 5)));
        expect(Option.getOrThrow(yield* Fiber.join(notified)).rows).toHaveLength(2);
        yield* made.settled;
        expect(yield* shown(entryA)).toEqual({ rows: ["a1=5"], pending: false });
        expect(yield* shown(entryB)).toEqual({ rows: ["b1=1", "count=1"], pending: true });

        if (!answered) {
          expect(caller.pollUnsafe()).toBeUndefined();
          yield* Deferred.succeed(gate, undefined);
        }

        yield* Fiber.join(caller);
        expect((yield* engine.status).pending).toMatchObject([{ mutation: "later" }]);
        yield* Deferred.succeed(laterGate, undefined);
        yield* Fiber.join(later);
        expect(yield* shown(entryB)).toEqual({ rows: ["b1=1"], pending: false });
        yield* expectNothingLeft(made);
      }),
    ));

test("a mutation whose write to a stream is already confirmed still drops when that stream gets a snapshot", () =>
  withEngine((made) =>
    Effect.gen(function* () {
      const engine = made.service;
      const entryA = yield* engine.entry(all, a);
      const entryB = yield* engine.entry(all, b);
      yield* made.settled;

      const caller = yield* Effect.forkChild(
        engine.mutate(
          Sync.mutation({
            name: "both",
            error: Schema.Never,
            optimistic: (tx) => {
              for (const params of [a, b]) tx.at(Items, params).item.upsert({ id: "x", total: 9 });
            },
            send: () => Effect.succeed(Sync.Txid.make({ txid: "both" })),
          }),
          {},
        ),
      );

      yield* waitPending(engine, "sent");

      // The segment on a drops, and the one on b waits for its own change. The change on b that
      // follows replays the mutation, whose last run then holds no write on a.
      yield* append(a, [row("x", 9, "both")]);
      yield* append(b, [row("b2", 2)]);
      yield* made.settled;
      expect(yield* shown(entryA)).toEqual({ rows: ["a1=1", "x=9"], pending: false });
      expect(yield* shown(entryB)).toEqual({ rows: ["b1=1", "b2=2", "x=9"], pending: true });
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* append(a, stored(row("a1", 1), row("x", 9, "both")));
      yield* Fiber.join(caller);
      expect(yield* shown(entryB)).toEqual({ rows: ["b1=1", "b2=2"], pending: false });
      yield* expectNothingLeft(made);
    }),
  ));

test("a dropped mutation releases the streams that only it used, and an unknowable token cannot fail it", () =>
  withEngine((made) =>
    Effect.gen(function* () {
      const engine = made.service;
      yield* engine.entry(all, a);
      yield* made.settled;
      const gate = yield* Deferred.make<void>();

      const caller = yield* Effect.forkChild(
        engine.mutate(
          Sync.mutation({
            name: "both",
            error: Schema.Never,
            optimistic: (tx) => {
              for (const params of [a, b]) tx.at(Items, params).item.upsert({ id: "x", total: 9 });
            },
            send: () =>
              Effect.as(
                Deferred.await(gate),
                Frontier.Token.make({ stream: "elsewhere", offset: "1" }),
              ),
          }),
          {},
        ),
      );

      yield* waitPending(engine, "sending");
      yield* made.settled;
      const follower = made.inspect(idB)?.follower;
      expect(follower?.pollUnsafe()).toBeUndefined();

      yield* append(a, stored(row("a1", 5)));
      yield* made.settled;
      expect(made.inspect(idB)).toBeUndefined();
      yield* Fiber.await(follower!);
      expect((yield* engine.status).pending).toHaveLength(1);

      yield* Deferred.succeed(gate, undefined);
      yield* Fiber.join(caller);
      yield* expectNothingLeft(made);
    }),
  ));
