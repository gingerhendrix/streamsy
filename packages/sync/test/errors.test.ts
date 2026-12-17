/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import {
  DecodeFault,
  InvalidReadRequest,
  InvalidStreamParams,
  MemoryStorage,
  NotSupported,
  Offset,
  OffsetGone,
  StorageFault,
  StreamGone,
  StreamId,
  StreamNotFound,
  Streamsy,
  TransportFault,
} from "@streamsy/core";
import { View } from "@streamsy/views";
import { Array, Effect, Exit, Fiber, Layer, Schedule, Schema, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { type CommitDiagnostics, makeEngine } from "../src/engine.ts";
import { StreamFaultReason } from "../src/errors.ts";
import { MutationOutcomeUnknown, Sync, SyncClosed, SyncStreamFault } from "../src/testing.ts";
import { inScope } from "./support/scope.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncErrors/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const all = Sync.query({ name: "all", args: Items.paramCodecs, view: View.from(Items, "item") });

const upsert = Sync.mutation({
  name: "upsert",
  args: { ...Items.paramCodecs, total: Schema.Finite },
  error: Schema.Never,
  optimistic: (tx, { workspace, total }) =>
    tx.at(Items, { workspace }).item.upsert({ id: "i1", total }),
  send: () => Effect.never,
});

const withMemory = <A, E>(program: Effect.Effect<A, E, Items | Sync.Engine>) =>
  program.pipe(
    Effect.provide(Layer.merge(Sync.layerMemory({ streams }), TestClock.layer())),
    Effect.runPromise,
  );

const id = StreamId.make("items/a");

test("SyncStreamFault.reason accepts each core follow and head failure", () => {
  const reasons = [
    [new StreamNotFound({ id }), false],
    [new StreamGone({ id }), false],
    [new InvalidReadRequest({ id, message: "bad offset" }), false],
    [new OffsetGone({ id, offset: Offset.make("1"), earliest: Offset.make("5") }), false],
    [new NotSupported({ id, feature: "long-poll" }), false],
    [new DecodeFault({ message: "bad row" }), false],
    [new StorageFault({ operation: "read", message: "busy", isRetryable: true }), true],
    [new TransportFault({ operation: "read", reason: "request", message: "offline" }), true],
    [
      new TransportFault({ operation: "read", reason: "response", status: 404, message: "gone" }),
      false,
    ],
  ] as const;

  for (const [reason, retryable] of reasons) {
    expect(Schema.is(StreamFaultReason)(reason)).toBe(true);

    const fault = new SyncStreamFault({ stream: id, reason });
    expect(Schema.is(SyncStreamFault)(fault)).toBe(true);
    expect(fault.isRetryable).toBe(retryable);
    expect(fault.message).toBe(`Stream ${id} stopped: ${reason.message}`);
  }
});

test("each error class has a message and is not retryable unless its reason is", () => {
  const closed = new SyncClosed();
  expect(closed.message).toBe("The sync engine is closed");
  expect(closed.isRetryable).toBe(false);

  const unknown = new MutationOutcomeUnknown({
    mutation: "save",
    txid: "t1",
    attempts: 1,
    cause: new Error("timeout"),
  });

  expect(unknown.message).toBe("The outcome of mutation save (txid t1) is unknown after 1 attempt");
  expect(unknown.isRetryable).toBe(false);
  expect(
    new MutationOutcomeUnknown({ mutation: "save", txid: "t1", attempts: 3, cause: undefined })
      .message,
  ).toContain("after 3 attempts");
});

test("entry and watch fail with InvalidStreamParams for a value that the route rejects", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;
      const bad = { workspace: "a/b" };

      const entered = yield* Effect.flip(Effect.scoped(engine.entry(all, bad)));
      expect(entered).toBeInstanceOf(InvalidStreamParams);
      expect(entered).toMatchObject({ stream: "items/:workspace", parameter: "workspace" });

      const watched = yield* Effect.flip(Stream.runHead(engine.watch(all, bad)));
      expect(watched).toBeInstanceOf(InvalidStreamParams);

      // A bad value opens no replica.
      expect((yield* engine.status).streams).toEqual([]);
    }),
  ));

test("a mutation with a bad route value fails with InvalidStreamParams and is not sent", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;

      const failure = yield* Effect.flip(engine.mutate(upsert, { workspace: "", total: 1 }));
      expect(failure).toBeInstanceOf(InvalidStreamParams);
      expect(yield* engine.status).toMatchObject({ pending: [], streams: [] });
    }),
  ));

test("engine close fails open results and waiting mutations, and later calls, with SyncClosed", () =>
  Effect.gen(function* () {
    const scope = yield* Scope.make("parallel");
    const context = yield* Layer.buildWithScope(Sync.layerMemory({ streams }), scope);
    const engine = yield* Effect.provideContext(Sync.Engine, context);
    yield* Effect.provideContext(Items, context).pipe(Effect.flatMap((s) => s.at(params).create()));

    // A held entry, and an entry whose last holder released it inside `linger`.
    const held = yield* engine.entry(all, params);
    yield* Stream.runHead(held.results);
    const [released, release] = yield* inScope(engine.entry({ ...all, name: "released" }, params));
    yield* Stream.runHead(released.results);
    yield* release;

    const results = yield* Stream.runDrain(held.results).pipe(Effect.forkChild);
    const waiting = yield* engine.mutate(upsert, { ...params, total: 2 }).pipe(Effect.forkChild);

    while ((yield* engine.status).pending.length === 0) yield* Effect.yieldNow;

    yield* Scope.close(scope, Exit.void);

    expect(yield* Effect.flip(Fiber.join(results))).toBeInstanceOf(SyncClosed);
    expect(yield* Effect.flip(Fiber.join(waiting))).toBeInstanceOf(SyncClosed);

    // An entry that closed because its holder left ends without an error.
    expect(Exit.isSuccess(yield* Effect.exit(Stream.runDrain(released.results)))).toBe(true);

    expect(yield* Effect.flip(Effect.scoped(engine.entry(all, params)))).toBeInstanceOf(SyncClosed);
    expect(yield* Effect.flip(Stream.runDrain(engine.watch(all, params)))).toBeInstanceOf(
      SyncClosed,
    );
    expect(yield* Effect.flip(engine.mutate(upsert, { ...params, total: 3 }))).toBeInstanceOf(
      SyncClosed,
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

class Transport extends Schema.TaggedError<Transport, { readonly brand: unique symbol }>()(
  "SyncErrorsTransport",
  {},
) {}

test("lastFailure.seq grows with each failure and is the seq of a published commit", () =>
  Effect.gen(function* () {
    const commits: CommitDiagnostics[] = [];

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();

      const { service: engine } = yield* makeEngine(
        { streams, retry: { send: { schedule: Schedule.recurs(0) } } },
        { onCommit: (commit) => commits.push(commit) },
        true,
      );

      const failing = Sync.mutation({
        name: "failing",
        error: Schema.Never,
        optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "i1", total: 1 }),
        send: () => Effect.fail(new Transport()),
      });

      const seqs: number[] = [];

      for (let i = 0; i < 3; i++) {
        const failure = yield* Effect.flip(engine.mutate(failing, {}));
        const { lastFailure } = yield* engine.status;

        expect(lastFailure?.error).toBe(failure);
        expect(lastFailure?.query).toBeUndefined();
        expect(Array.map(commits, (commit) => commit.seq)).toContain(lastFailure?.seq);
        seqs.push(lastFailure?.seq ?? 0);
      }

      expect(seqs[0]).toBeLessThan(seqs[1] ?? 0);
      expect(seqs[1]).toBeLessThan(seqs[2] ?? 0);
    }).pipe(Effect.provide(MemoryStorage.layer(streams)));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));
