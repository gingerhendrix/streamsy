/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import { DurableState, Frontier, MemoryStorage, Streamsy, TransportFault } from "@streamsy/core";
import { View } from "@streamsy/views";
import {
  Array,
  Clock,
  Deferred,
  Duration,
  Effect,
  Fiber,
  Layer,
  Option,
  Order,
  Schedule,
  Schema,
  Stream,
} from "effect";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { makeEngine } from "../src/engine.ts";
import { MutationOutcomeUnknown, MutationUnconfirmed, Sync, SyncClosed } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncConfirm/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const id = Items.address(params).id;

const all = Sync.query({
  name: "all",
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
});

class Refusal extends Schema.TaggedError<Refusal, { readonly brand: unique symbol }>()(
  "SyncConfirmRefusal",
  {},
) {}

/** A plain typed error with no `isRetryable`, as an `HttpClientError` is. */
class Plain extends Schema.TaggedError<Plain, { readonly brand: unique symbol }>()(
  "SyncConfirmPlain",
  {},
) {}

const disconnected = new TransportFault({
  operation: "read",
  reason: "request",
  message: "down",
});

const withMemory = <A, E>(
  program: Effect.Effect<A, E, Items | Sync.Engine>,
  options: Omit<Sync.Options<typeof streams>, "streams"> = {},
) =>
  program.pipe(
    Effect.provide(Layer.merge(Sync.layerMemory({ streams, ...options }), TestClock.layer())),
    Effect.runPromise,
  );

const put = Effect.fn("SyncConfirm.put")(function* (
  item: string,
  total: number,
  options: { readonly txid?: string; readonly close?: boolean } = {},
) {
  const state = yield* Items;
  const headers = options.txid === undefined ? {} : { headers: { txid: options.txid } };

  return yield* state
    .at(params)
    .append(
      DurableState.changes(Items.address(params), [
        DurableState.upsert("item", { id: item, total }, headers),
      ]),
      options.close === true ? { close: true } : undefined,
    );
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

/** Answers a txid that no change carries. */
const unstamped = (options: { readonly confirmTimeout?: Duration.Input } = {}) =>
  Sync.mutation({
    name: "unstamped",
    error: Schema.Never,
    optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "x", total: 9 }),
    send: (_args, { txid }) => Effect.succeed(Sync.Txid.make({ txid })),
    ...options,
  });

const rowIds = (result: Sync.Result<ReadonlyArray<{ readonly id: string }>>) =>
  Array.sort(
    Array.map(result.rows, (row) => row.id),
    Order.String,
  );

test("a confirmation that never arrives fails mutate with MutationUnconfirmed after confirmTimeout", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put("i1", 1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const caller = yield* engine.mutate(unstamped(), {}).pipe(Effect.flip, Effect.forkChild);
      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      expect(sent.pending[0]?.sentAt).toBe(yield* Clock.currentTimeMillis);
      expect(rowIds(yield* first(entry))).toEqual(["i1", "x"]);

      // The default is 30 seconds.
      yield* TestClock.adjust(Duration.millis(29_999));
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* TestClock.adjust(1);
      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ mutation: "unstamped", streams: [id] });
      expect(failure).toHaveProperty("isRetryable", false);

      const status = yield* engine.status;
      expect(status.pending).toEqual([]);
      expect(status.lastFailure?.error).toBe(failure);
      expect(yield* first(entry)).toMatchObject({
        rows: [{ id: "i1" }],
        pending: false,
      });
    }).pipe(Effect.scoped),
  ));

test("the deadline does not pass while the replica is offline, and restarts when it is back", () =>
  Effect.gen(function* () {
    let offline = false;
    let cut = yield* Deferred.make<void>();

    // Fail each read while offline. `cut` ends the long poll that is waiting when the link drops.
    const gated =
      <A, E>(read: Effect.Effect<A, E>) =>
      (current: Deferred.Deferred<void>) =>
        offline
          ? Effect.fail(disconnected)
          : Effect.raceFirst(
              read,
              Effect.andThen(Deferred.await(current), Effect.fail(disconnected)),
            );

    const wire = Layer.effect(
      Items,
      Effect.map(Items, (state) => {
        return {
          ...state,
          wire: {
            ...state.wire,
            read: (stream, options) => gated(state.wire.read(stream, options))(cut),
            readNext: (stream, options) => gated(state.wire.readNext(stream, options))(cut),
          },
        };
      }),
    ).pipe(Layer.provideMerge(MemoryStorage.layer(streams)));

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put("i1", 1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const caller = yield* engine.mutate(unstamped(), {}).pipe(Effect.flip, Effect.forkChild);
      yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");

      offline = true;
      yield* Deferred.succeed(cut, undefined);
      yield* waitStatus(engine, (s) => !s.online);

      // The deadline arrives while the replica is offline. The mutation keeps waiting.
      yield* TestClock.adjust("12 seconds");
      expect(caller.pollUnsafe()).toBeUndefined();
      expect((yield* engine.status).pending).toMatchObject([{ state: "sent" }]);

      // Back online: a read returns the row that arrived meanwhile.
      yield* put("i2", 2);
      cut = yield* Deferred.make<void>();
      offline = false;
      yield* TestClock.adjust(50);
      yield* waitStatus(engine, (s) => s.online);

      yield* TestClock.adjust("9 seconds");
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* TestClock.adjust("1 second");
      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect((yield* engine.status).pending).toEqual([]);
      expect(rowIds(yield* first(entry))).toEqual(["i1", "i2"]);
    }).pipe(
      Effect.provide(
        Layer.effect(
          Sync.Engine,
          Effect.map(
            makeEngine({
              streams,
              confirmTimeout: "10 seconds",
              retry: { follow: Schedule.spaced(50) },
            }),
            (made) => made.service,
          ),
        ).pipe(Layer.provideMerge(wire)),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("confirmTimeout: Duration.infinity waits until the confirmation arrives", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const { txid, settled } = yield* Effect.gen(function* () {
        const caller = yield* engine.mutate(unstamped(), {}).pipe(Effect.forkChild);
        const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");

        return { txid: sent.pending[0]?.txid ?? "", settled: caller };
      });

      yield* TestClock.adjust("1 hour");
      expect(settled.pollUnsafe()).toBeUndefined();

      yield* put("x", 9, { txid });
      yield* Fiber.join(settled);
      expect(yield* first(entry)).toMatchObject({
        rows: [{ id: "x", total: 9 }],
        pending: false,
      });
    }).pipe(Effect.scoped),
    { confirmTimeout: Duration.infinity },
  ));

// A mutation whose `optimistic` touches no stream holds no segment. The clock never moves in
// these tests, so `mutate` settles without reaching `confirmTimeout`.
test("a mutation with no reads confirms at once when send answers a token", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const appended = yield* put("i1", 1);
      const engine = yield* Sync.Engine;
      const startedAt = yield* Clock.currentTimeMillis;

      yield* engine.mutate(
        Sync.mutation({
          name: "server-only",
          error: Schema.Never,
          optimistic: () => {},
          send: () => Effect.succeed(Frontier.token(Items.address(params), appended)),
        }),
        {},
      );

      expect(yield* Clock.currentTimeMillis).toBe(startedAt);
      expect((yield* engine.status).pending).toEqual([]);
    }).pipe(Effect.scoped),
  ));

test("a mutation with no reads confirms at once when send answers a Txid", () =>
  withMemory(
    Effect.gen(function* () {
      const engine = yield* Sync.Engine;
      const startedAt = yield* Clock.currentTimeMillis;

      yield* engine.mutate(
        Sync.mutation({
          name: "server-only",
          error: Schema.Never,
          optimistic: () => {},
          send: (_args, { txid }) => Effect.succeed(Sync.Txid.make({ txid })),
        }),
        {},
      );

      expect(yield* Clock.currentTimeMillis).toBe(startedAt);
      expect((yield* engine.status).pending).toEqual([]);
    }).pipe(Effect.scoped),
  ));

test("a mutation's confirmTimeout overrides the layer's", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const short = yield* engine
        .mutate(unstamped({ confirmTimeout: "5 seconds" }), {})
        .pipe(Effect.flip, Effect.forkChild);

      const endless = yield* engine
        .mutate(unstamped({ confirmTimeout: Duration.infinity }), {})
        .pipe(Effect.forkChild);

      yield* waitStatus(
        engine,
        (s) => s.pending.length === 2 && Array.every(s.pending, (p) => p.state === "sent"),
      );

      yield* TestClock.adjust("5 seconds");
      expect(yield* Fiber.join(short)).toBeInstanceOf(MutationUnconfirmed);

      yield* TestClock.adjust("1 hour");
      expect(endless.pollUnsafe()).toBeUndefined();
      expect((yield* engine.status).pending).toHaveLength(1);
    }).pipe(Effect.scoped),
    { confirmTimeout: "1 minute" },
  ));

test("a stream that closes ends the mutations that wait on it and keeps the entry's rows", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put("i1", 1);
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const answer = yield* Deferred.make<void>();

      // One mutation has its answer at the close, one is still sending, and one is confirmed by
      // the closed batch itself.
      const waiting = yield* engine.mutate(unstamped(), {}).pipe(Effect.flip, Effect.forkChild);

      const sending = yield* engine
        .mutate(
          Sync.mutation({
            name: "slow",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "y", total: 8 }),
            send: (_args, { txid }) => Effect.as(Deferred.await(answer), Sync.Txid.make({ txid })),
          }),
          {},
        )
        .pipe(Effect.flip, Effect.forkChild);

      let closing = "";

      const confirmed = yield* engine
        .mutate(
          Sync.mutation({
            name: "last",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "z", total: 7 }),
            send: (_args, { txid }) =>
              Effect.sync(() => {
                closing = txid;

                return Sync.Txid.make({ txid });
              }),
          }),
          {},
        )
        .pipe(Effect.forkChild);

      yield* waitStatus(
        engine,
        (s) => Array.filter(s.pending, (p) => p.state === "sent").length === 2,
      );

      yield* put("z", 7, { txid: closing, close: true });
      yield* Fiber.join(confirmed);

      const failure = yield* Fiber.join(waiting);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ mutation: "unstamped", streams: [id] });

      // The sending mutation gets its confirmation pass when its answer arrives.
      expect(sending.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(answer, undefined);
      expect(yield* Fiber.join(sending)).toMatchObject({
        _tag: "MutationUnconfirmed",
      });

      const status = yield* engine.status;
      expect(status.streams).toMatchObject([{ id, closed: true, caughtUp: true }]);
      expect(status.pending).toEqual([]);
      const final = yield* first(entry);
      expect(rowIds(final)).toEqual(["i1", "z"]);
      expect(final.pending).toBe(false);
    }).pipe(Effect.scoped),
  ));

test("a mutation that starts on a closed stream settles after one confirmation pass", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put("i1", 1, { close: true });
      const engine = yield* Sync.Engine;

      // A closed stream counts as caught up for the first result.
      const entry = yield* engine.entry(all, params);
      expect(rowIds(yield* first(entry))).toEqual(["i1"]);
      expect((yield* engine.status).streams).toMatchObject([{ closed: true, caughtUp: true }]);

      const failure = yield* Effect.flip(engine.mutate(unstamped(), {}));
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ streams: [id] });

      // A void answer needs no confirmation.
      yield* engine.mutate(
        Sync.mutation({
          name: "void",
          error: Schema.Never,
          optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "v", total: 0 }),
          send: () => Effect.void,
        }),
        {},
      );
      expect(rowIds(yield* first(entry))).toEqual(["i1"]);
    }).pipe(Effect.scoped),
  ));

test("a follower that ends without a closed batch closes the replica", () =>
  Effect.gen(function* () {
    const end = yield* Deferred.make<void>();

    yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      yield* put("i1", 1);

      const { service: engine } = yield* makeEngine(
        { streams },
        {
          follow: (source) =>
            Stream.concat(
              Stream.take(source.follow, 1),
              Stream.drain(Stream.fromEffect(Deferred.await(end))),
            ),
        },
      );

      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const caller = yield* engine.mutate(unstamped(), {}).pipe(Effect.flip, Effect.forkChild);
      yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");

      yield* Deferred.succeed(end, undefined);
      expect(yield* Fiber.join(caller)).toBeInstanceOf(MutationUnconfirmed);
      expect((yield* engine.status).streams).toMatchObject([{ closed: true, caughtUp: true }]);
      expect(rowIds(yield* first(entry))).toEqual(["i1"]);
    }).pipe(Effect.provide(MemoryStorage.layer(streams)));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));

test("a plain typed send error is not retried and ends with MutationOutcomeUnknown", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const contexts: Sync.SendContext[] = [];
      const states: string[] = [];

      const failure = yield* engine
        .mutate(
          Sync.mutation({
            name: "plain",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "p", total: 1 }),
            send: (_args, context) =>
              Effect.suspend(() => {
                contexts.push(context);

                return Effect.fail(new Plain());
              }),
          }),
          {},
        )
        .pipe(
          Effect.flip,
          Effect.tap(() =>
            Effect.map(engine.status, (s) => states.push(...Array.map(s.pending, (p) => p.state))),
          ),
        );

      expect(contexts).toEqual([
        {
          txid: Schema.is(MutationOutcomeUnknown)(failure) ? failure.txid : "",
          attempt: 1,
        },
      ]);
      expect(failure).toBeInstanceOf(MutationOutcomeUnknown);
      expect(failure).toMatchObject({
        mutation: "plain",
        attempts: 1,
        cause: new Plain(),
      });
      expect(states).toEqual([]);
      expect(yield* first(entry)).toMatchObject({ rows: [], pending: false });
    }).pipe(Effect.scoped),
  ));

test("retry.while retries with the same txid and the next attempt number", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);
      const contexts: Sync.SendContext[] = [];

      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "transient",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "t", total: 2 }),
            send: (_args, context) =>
              Effect.gen(function* () {
                contexts.push(context);

                if (context.attempt === 1) return yield* new Plain();

                return Frontier.token(
                  Items.address(params),
                  yield* put("t", 2, { txid: context.txid }),
                );
              }),
            retry: { while: Schema.is(Plain) },
          }),
          {},
        )
        .pipe(Effect.forkChild);

      const unknown = yield* waitStatus(engine, (s) => s.pending[0]?.state === "unknown");
      const txid = unknown.pending[0]?.txid;

      yield* TestClock.adjust(100);
      yield* Fiber.join(caller);
      expect(contexts).toEqual([
        { txid, attempt: 1 },
        { txid, attempt: 2 },
      ]);
      expect(yield* first(entry)).toMatchObject({
        rows: [{ id: "t", total: 2 }],
        pending: false,
      });
    }).pipe(Effect.scoped),
  ));

test("a refusal is never retried, whatever retry.while says", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      let attempts = 0;

      const failure = yield* Effect.flip(
        engine.mutate(
          Sync.mutation({
            name: "refused",
            error: Refusal,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "r", total: 3 }),
            send: () =>
              Effect.suspend(() => {
                attempts++;

                return Effect.fail(new Refusal());
              }),
            retry: { while: () => true },
          }),
          {},
        ),
      );

      expect(failure).toBeInstanceOf(Refusal);
      expect(attempts).toBe(1);
      expect((yield* engine.status).lastFailure).toBeUndefined();
    }).pipe(Effect.scoped),
  ));

test("each send attempt runs in its own scope, and Options.retry.send is the default policy", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const log: string[] = [];

      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "scoped",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "s", total: 4 }),
            send: (_args, { attempt }) =>
              Effect.gen(function* () {
                yield* Effect.acquireRelease(
                  Effect.sync(() => log.push(`acquire ${attempt}`)),
                  () => Effect.sync(() => log.push(`release ${attempt}`)),
                );

                if (attempt === 1) return yield* new Plain();

                return yield* Effect.sync(() => void log.push(`answer ${attempt}`));
              }),
          }),
          {},
        )
        .pipe(Effect.forkChild);

      yield* waitStatus(engine, (s) => s.pending[0]?.state === "unknown");
      expect(log).toEqual(["acquire 1", "release 1"]);

      yield* TestClock.adjust(10);
      yield* Fiber.join(caller);
      expect(log).toEqual(["acquire 1", "release 1", "acquire 2", "answer 2", "release 2"]);
    }).pipe(Effect.scoped),
    {
      retry: {
        send: { while: Schema.is(Plain), schedule: Schedule.spaced(10) },
      },
    },
  ));

test("a mutation waiting for its confirmation fails with SyncClosed when the engine closes", () =>
  Effect.gen(function* () {
    const caller = yield* Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const fiber = yield* engine.mutate(unstamped(), {}).pipe(Effect.flip, Effect.forkDetach);
      yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");

      return fiber;
    }).pipe(Effect.provide(Sync.layerMemory({ streams })));

    expect(yield* Fiber.join(caller)).toBeInstanceOf(SyncClosed);
  }).pipe(Effect.provide(TestClock.layer()), Effect.runPromise));

// Several confirmations (design 7.4): a transaction is confirmable when each confirmation is
// reached on one or more of its replicas, and a written segment then drops once its own replica
// reached one or more of them.

const putAt = Effect.fn("SyncConfirm.putAt")(function* (
  workspace: string,
  item: string,
  total: number,
  options: { readonly txid?: string; readonly close?: boolean } = {},
) {
  const state = yield* Items;
  const headers = options.txid === undefined ? {} : { headers: { txid: options.txid } };

  return yield* state
    .at({ workspace })
    .append(
      DurableState.changes(Items.address({ workspace }), [
        DurableState.upsert("item", { id: item, total }, headers),
      ]),
      options.close === true ? { close: true } : undefined,
    );
});

const offsetOf = (status: Sync.Status, stream: string) =>
  Array.findFirst(status.streams, (s) => s.id === stream).pipe(
    Option.map((s) => s.offset),
    Option.getOrUndefined,
  );

test("two Txid values: one arriving keeps the mutation pending with both rows shown, and the second settles it", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "two-txids",
            error: Schema.Never,
            optimistic: (tx) => {
              tx.at(Items, params).item.upsert({ id: "a", total: 1 });
              tx.at(Items, params).item.upsert({ id: "b", total: 2 });
            },
            send: (_args, { txid }) =>
              Effect.succeed([
                Sync.Txid.make({ txid: `${txid}-a` }),
                Sync.Txid.make({ txid: `${txid}-b` }),
              ]),
          }),
          {},
        )
        .pipe(Effect.forkChild);

      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      const txid = sent.pending[0]!.txid;
      const before = offsetOf(sent, id);

      // Only the change with the first txid arrives. Today's rule confirmed on it.
      yield* put("a", 1, { txid: `${txid}-a` });
      yield* waitStatus(engine, (s) => offsetOf(s, id) !== before);
      expect(caller.pollUnsafe()).toBeUndefined();
      expect((yield* engine.status).pending).toMatchObject([{ txid, state: "sent" }]);
      const waiting = yield* first(entry);
      expect(rowIds(waiting)).toEqual(["a", "b"]);
      expect(waiting.pending).toBe(true);

      yield* put("b", 2, { txid: `${txid}-b` });
      yield* Fiber.join(caller);
      expect((yield* engine.status).pending).toEqual([]);
      expect(yield* first(entry)).toMatchObject({
        rows: [{ id: "a" }, { id: "b" }],
        pending: false,
      });
    }).pipe(Effect.scoped),
  ));

test("a confirmation that no replica of the transaction can reach ends in MutationUnconfirmed after confirmTimeout", () =>
  withMemory(
    Effect.gen(function* () {
      yield* (yield* Items).at(params).create();
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* first(entry);

      // The Txid arrives on the written replica. The token names a stream that no replica of the
      // transaction follows or has in a frontier. The old rule skipped it and confirmed on the
      // Txid.
      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "unreachable",
            error: Schema.Never,
            optimistic: (tx) => tx.at(Items, params).item.upsert({ id: "u", total: 3 }),
            send: (_args, { txid }) =>
              Effect.as(put("u", 3, { txid }), [
                Sync.Txid.make({ txid }),
                { stream: "events/elsewhere", offset: "0000000000000001" },
              ]),
          }),
          {},
        )
        .pipe(Effect.flip, Effect.forkChild);

      yield* waitStatus(
        engine,
        (s) => s.pending[0]?.state === "sent" && offsetOf(s, id) !== undefined,
      );
      yield* first(entry, (result) => result.pending && rowIds(result).includes("u"));

      yield* TestClock.adjust(Duration.millis(29_999));
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* TestClock.adjust(1);
      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ mutation: "unreachable", streams: [id] });
      // The change itself arrived, so the confirmed row stays.
      expect(yield* first(entry)).toMatchObject({ rows: [{ id: "u", total: 3 }], pending: false });
    }).pipe(Effect.scoped),
  ));

test("a closed replica that reached its confirmation waits for the transaction's other replica", () =>
  withMemory(
    Effect.gen(function* () {
      const other = { workspace: "b" };
      const otherId = Items.address(other).id;
      yield* (yield* Items).at(params).create();
      yield* (yield* Items).at(other).create();
      const engine = yield* Sync.Engine;
      const entryA = yield* engine.entry(all, params);
      const entryB = yield* engine.entry(all, other);
      yield* first(entryA);
      yield* first(entryB);

      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "both",
            error: Schema.Never,
            optimistic: (tx) => {
              tx.at(Items, params).item.upsert({ id: "x", total: 1 });
              tx.at(Items, other).item.upsert({ id: "y", total: 2 });
            },
            send: (_args, { txid }) =>
              Effect.succeed([
                Sync.Txid.make({ txid: `${txid}-a` }),
                Sync.Txid.make({ txid: `${txid}-b` }),
              ]),
          }),
          {},
        )
        .pipe(Effect.forkChild);

      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      const txid = sent.pending[0]!.txid;

      // a closes with its confirmation. b's has not arrived, so a keeps its segment and the
      // mutation still waits.
      yield* putAt("a", "x", 1, { txid: `${txid}-a`, close: true });
      yield* waitStatus(engine, (s) => Array.some(s.streams, (stream) => stream.closed));
      expect(caller.pollUnsafe()).toBeUndefined();
      expect((yield* first(entryA)).pending).toBe(true);

      yield* putAt("b", "y", 2, { txid: `${txid}-b` });
      yield* Fiber.join(caller);
      const status = yield* engine.status;
      expect(status.pending).toEqual([]);
      expect(
        Array.sort(
          Array.map(status.streams, (s) => s.id),
          Order.String,
        ),
      ).toEqual(Array.sort([id, otherId], Order.String));
      expect(yield* first(entryA)).toMatchObject({ rows: [{ id: "x" }], pending: false });
      expect(yield* first(entryB)).toMatchObject({ rows: [{ id: "y" }], pending: false });
    }).pipe(Effect.scoped),
  ));

test("a replay reads a stream whose segment dropped while the mutation is pending on another stream", () =>
  withMemory(
    Effect.gen(function* () {
      const a = { workspace: "a" };
      const b = { workspace: "b" };
      const idA = Items.address(a).id;
      yield* (yield* Items).at(a).create();
      yield* (yield* Items).at(b).create();
      yield* putAt("a", "i1", 7);
      const engine = yield* Sync.Engine;
      // Only stream b has a query. The mutation alone holds stream a.
      const entryB = yield* engine.entry(all, b);
      yield* first(entryB);
      const gate = yield* Deferred.make<void>();

      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "copy",
            error: Schema.Never,
            optimistic: (tx) => {
              const source = tx.at(Items, a).item.get("i1");
              tx.at(Items, a).item.upsert({ id: "x", total: 1 });

              if (source !== undefined)
                tx.at(Items, b).item.upsert({ id: "copy", total: source.total });
            },
            send: (_args, { txid }) => Effect.as(Deferred.await(gate), Sync.Txid.make({ txid })),
          }),
          {},
        )
        .pipe(Effect.forkChild);

      yield* first(entryB, (result) => rowIds(result).includes("copy"));
      yield* Deferred.succeed(gate, undefined);
      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      const txid = sent.pending[0]!.txid;

      // The confirmation reaches stream a first, so the segment there drops.
      yield* putAt("a", "x", 1, { txid });
      yield* waitStatus(engine, (s) => offsetOf(s, idA) !== offsetOf(sent, idA));
      expect(yield* first(entryB)).toMatchObject({ rows: [{ id: "copy" }], pending: true });

      // Another client's change on b replays the mutation, which reads a again.
      yield* putAt("b", "other", 1);
      const replayed = yield* first(entryB, (result) => rowIds(result).includes("other"));
      expect(rowIds(replayed)).toEqual(["copy", "other"]);
      expect(replayed.pending).toBe(true);
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* putAt("b", "copy", 7, { txid });
      yield* Fiber.join(caller);
      const settled = yield* first(entryB);
      expect(rowIds(settled)).toEqual(["copy", "other"]);
      expect(settled.pending).toBe(false);
    }).pipe(Effect.scoped),
  ));

test("an overdue mutation gets a new deadline when the segment on its offline replica drops", () =>
  Effect.gen(function* () {
    const workspaces = ["a", "b", "c"];
    const idA = Items.address({ workspace: "a" }).id;
    const idC = Items.address({ workspace: "c" }).id;
    let offline = false;
    const cut = yield* Deferred.make<void>();

    // Only stream a goes offline. `cut` ends its long poll that is waiting when the link drops.
    const gated = <A, E>(stream: string, read: Effect.Effect<A, E>) =>
      stream !== idA
        ? read
        : offline
          ? Effect.fail(disconnected)
          : Effect.raceFirst(read, Effect.andThen(Deferred.await(cut), Effect.fail(disconnected)));

    const wire = Layer.effect(
      Items,
      Effect.map(Items, (state) => ({
        ...state,
        wire: {
          ...state.wire,
          read: (stream, options) => gated(stream, state.wire.read(stream, options)),
          readNext: (stream, options) => gated(stream, state.wire.readNext(stream, options)),
        },
      })),
    ).pipe(Layer.provideMerge(MemoryStorage.layer(streams)));

    yield* Effect.gen(function* () {
      for (const workspace of workspaces) yield* (yield* Items).at({ workspace }).create();
      const engine = yield* Sync.Engine;

      // Two confirmations over three written streams. b reaches neither.
      const caller = yield* engine
        .mutate(
          Sync.mutation({
            name: "three",
            error: Schema.Never,
            confirmTimeout: "10 seconds",
            optimistic: (tx) => {
              for (const workspace of workspaces)
                tx.at(Items, { workspace }).item.upsert({ id: "x", total: 1 });
            },
            send: (_args, { txid }) =>
              Effect.succeed([
                Sync.Txid.make({ txid: `${txid}-1` }),
                Sync.Txid.make({ txid: `${txid}-2` }),
              ]),
          }),
          {},
        )
        .pipe(Effect.flip, Effect.forkChild);

      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      const txid = sent.pending[0]!.txid;

      // a reaches the first confirmation and goes offline. The deadline passes while it is.
      yield* putAt("a", "x", 1, { txid: `${txid}-1` });
      yield* waitStatus(engine, (s) => offsetOf(s, idA) !== offsetOf(sent, idA));
      offline = true;
      yield* Deferred.succeed(cut, undefined);
      yield* waitStatus(engine, (s) => !s.online);
      yield* TestClock.adjust("10 seconds");
      expect(caller.pollUnsafe()).toBeUndefined();

      // c reaches the second confirmation. The segments on a and c drop, and b holds no
      // offline replica, so a new deadline starts.
      yield* putAt("c", "x", 1, { txid: `${txid}-2` });
      yield* waitStatus(engine, (s) => offsetOf(s, idC) !== offsetOf(sent, idC));
      yield* TestClock.adjust(Duration.millis(9_999));
      expect(caller.pollUnsafe()).toBeUndefined();

      yield* TestClock.adjust(1);
      expect(caller.pollUnsafe()).toBeDefined();
      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ streams: [Items.address({ workspace: "b" }).id] });
    }).pipe(
      Effect.provide(
        Layer.effect(
          Sync.Engine,
          Effect.map(
            makeEngine({ streams, retry: { follow: Schedule.spaced(50) } }),
            (made) => made.service,
          ),
        ).pipe(Layer.provideMerge(wire)),
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise));
