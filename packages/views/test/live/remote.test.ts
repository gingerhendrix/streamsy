/* oxlint-disable effecttsgo/strict-effect-provide -- Each page builds its own services at the test entry point. */
import { it } from "@effect/vitest";
import { DurableState, Streamsy } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { RemoteStreams } from "@streamsy/http";
import { ProjectionFault } from "@streamsy/projection";
import {
  Predicate,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Queue,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { FetchHttpClient } from "effect/http";
import { expect } from "vitest";
import { View, type LiveSnapshot } from "../../src/index.ts";
import { orders, Shop } from "../circuit/support/shop.ts";
import { awaitMatch } from "./support.ts";

const child = Effect.acquireRelease(
  Effect.sync(() =>
    Bun.spawn([process.execPath, `${import.meta.dirname}/remote-server.ts`], {
      stdout: "pipe",
      stderr: "inherit",
    }),
  ),
  (server) =>
    Effect.sync(() => server.kill()).pipe(Effect.andThen(Effect.promise(() => server.exited))),
);

const page = Effect.gen(function* () {
  const server = yield* child;
  const reader = server.stdout.getReader();
  const { value } = yield* Effect.promise(() => reader.read());
  const baseUrl = new TextDecoder().decode(value).trim();

  return RemoteStreams.layer(Streamsy.group(Shop), { baseUrl }).pipe(
    Layer.provide(FetchHttpClient.layer),
  );
});

it.live("follows and catches up with a State stream on a real HTTP server", () =>
  Effect.gen(function* () {
    const host = yield* page;

    yield* Effect.gen(function* () {
      const params = { shop: "remote" };
      const shop = yield* Shop;
      yield* shop.at(params).create();
      const order = { orderId: "o1", customerId: "c1", total: 10 };

      const change = DurableState.changes(Shop, [DurableState.upsert("order", order)]);

      const initial = yield* shop.at(params).append(change);

      const live = yield* View.live({
        id: "remote-state-probe",
        params: Shop.paramCodecs,
        views: { orders },
      }).open(params);

      yield* live.caughtUp;
      expect(yield* live.snapshot).toEqual({
        rows: { orders: [order] },
        offsets: { [Shop.key]: initial.offset },
        caughtUp: true,
      });

      const nextOrder = { ...order, total: 11 };

      const next = yield* shop
        .at(params)
        .append(DurableState.changes(Shop, [DurableState.upsert("order", nextOrder)]));

      const snapshots = yield* live.snapshots.pipe(
        Stream.filter(({ offsets }) => offsets[Shop.key] === next.offset),
        Stream.take(1),
        Stream.runCollect,
        Effect.timeout("3 seconds"),
      );

      expect(snapshots[0]?.rows.orders).toEqual([nextOrder]);
    }).pipe(Effect.provide(host));
  }).pipe(Effect.scoped),
);

for (const closed of [false, true])
  it.live(`catches up with an empty ${closed ? "closed" : "open"} remote input`, () =>
    Effect.gen(function* () {
      const host = yield* page;

      yield* Effect.gen(function* () {
        const params = { shop: "empty" };
        const shop = yield* Shop;
        yield* shop.at(params).create();

        if (closed) yield* shop.at(params).append([], { close: true });

        const live = yield* View.live({
          id: "remote-empty",
          params: Shop.paramCodecs,
          views: { orders },
        }).open(params);

        yield* live.caughtUp.pipe(Effect.timeout("3 seconds"));
        expect(yield* live.snapshot).toEqual({
          rows: { orders: [] },
          // The close commits a unit, which saves the real offset. An open empty input stays "-1".
          offsets: { [Shop.key]: closed ? ZERO_OFFSET : "-1" },
          caughtUp: true,
        });
      }).pipe(Effect.provide(host));
    }).pipe(Effect.scoped),
  );

it.live("replays and follows the same remote State from two independent page layers", () =>
  Effect.gen(function* () {
    const host = yield* page;
    const firstPage = yield* Layer.build(host);
    const secondPage = yield* Layer.build(Layer.fresh(host));
    const params = { shop: "two-pages" };
    const order = { orderId: "o1", customerId: "c1", total: 3 };

    const append = (total: number) =>
      Shop.use((shop) =>
        shop
          .at(params)
          .append(DurableState.changes(Shop, [DurableState.upsert("order", { ...order, total })])),
      ).pipe(Effect.provideContext(firstPage));

    yield* Shop.use((shop) => shop.at(params).create()).pipe(Effect.provideContext(firstPage));
    yield* append(3);

    const declaration = View.live({
      id: "remote-orders",
      params: Shop.paramCodecs,
      views: { orders },
    });

    const shop = Context.get(firstPage, Shop);
    let waiting = 0;

    const observed = Context.add(firstPage, Shop, {
      ...shop,
      wire: {
        ...shop.wire,
        readNext: (...args) =>
          Effect.acquireUseRelease(
            Effect.sync(() => {
              waiting++;
            }),
            () => shop.wire.readNext(...args),
            () =>
              Effect.sync(() => {
                waiting--;
              }),
          ),
      },
    });

    const scope = yield* Scope.fork(yield* Effect.scope);

    const first = yield* declaration
      .open(params)
      .pipe(Scope.provide(scope), Effect.provideContext(observed));

    const second = yield* declaration.open(params).pipe(Effect.provideContext(secondPage));

    yield* Effect.all([first.caughtUp, second.caughtUp], { concurrency: "unbounded" });
    expect((yield* first.snapshot).rows.orders).toEqual([order]);
    expect((yield* second.snapshot).rows.orders).toEqual([order]);

    yield* append(4);
    yield* awaitMatch(first.snapshot, ({ rows }) => rows.orders[0]?.total === 4);
    yield* awaitMatch(second.snapshot, ({ rows }) => rows.orders[0]?.total === 4);

    yield* awaitMatch(
      Effect.sync(() => waiting),
      (active) => active > 0,
    );
    yield* Scope.close(scope, Exit.void);
    expect(waiting).toBe(0);
    yield* append(5);
    expect(
      (yield* awaitMatch(second.snapshot, ({ rows }) => rows.orders[0]?.total === 5)).caughtUp,
    ).toBe(true);
  }).pipe(Effect.scoped),
);

it.live("recovers from refused HTTP heads and reads, and signals caughtUp once", () =>
  Effect.gen(function* () {
    const host = yield* page;

    yield* Effect.gen(function* () {
      const params = { shop: "recovering" };
      const shop = yield* Shop;
      const order = { orderId: "o1", customerId: "c1", total: 10 };

      yield* shop.at(params).create();

      const { offset } = yield* shop
        .at(params)
        .append(DurableState.changes(Shop, [DurableState.upsert("order", order)]));

      const retryHead = yield* Deferred.make<void>();
      const retryRead = yield* Deferred.make<void>();
      const refusedHead = yield* Deferred.make<void>();
      const refusedRead = yield* Deferred.make<void>();

      const retry = Schedule.spaced("10 millis").pipe(
        Schedule.tap(({ input }) => {
          if (!Schema.is(ProjectionFault)(input)) return Effect.void;

          // The fault's reason is the transport fault of the refused call.
          return Predicate.isTagged(input.reason, "TransportFault") &&
            input.reason.operation === "head"
            ? Deferred.succeed(refusedHead, undefined).pipe(
                Effect.andThen(Deferred.await(retryHead)),
              )
            : Deferred.succeed(refusedRead, undefined).pipe(
                Effect.andThen(Deferred.await(retryRead)),
              );
        }),
      );

      const scope = yield* Scope.fork(yield* Effect.scope);

      const reader = yield* View.live({
        id: "recovering",
        params: Shop.paramCodecs,
        views: { orders },
        retry,
      })
        .open(params)
        .pipe(Scope.provide(scope));

      const updates = yield* Queue.unbounded<LiveSnapshot<{ orders: typeof orders }>>();

      const subscriber = yield* reader.snapshots.pipe(
        Stream.tap((snapshot) => Queue.offer(updates, snapshot)),
        Stream.runCollect,
        Effect.forkScoped,
      );

      const initial = yield* Queue.take(updates);
      expect(initial).toEqual({
        rows: { orders: [] },
        offsets: { [Shop.key]: "-1" },
        caughtUp: false,
      });
      yield* Deferred.succeed(retryRead, undefined);
      const replayed = yield* Queue.take(updates);
      expect(replayed).toEqual({
        rows: { orders: [order] },
        offsets: { [Shop.key]: offset },
        caughtUp: false,
      });
      expect(yield* reader.snapshot).toBe(replayed);

      yield* Deferred.succeed(retryHead, undefined);
      yield* reader.caughtUp;
      expect(yield* Deferred.isDone(refusedHead)).toBe(true);
      expect(yield* Deferred.isDone(refusedRead)).toBe(true);
      const ready = yield* Queue.take(updates);
      expect(ready).toEqual({ ...replayed, caughtUp: true });
      expect(ready.rows.orders).toBe(replayed.rows.orders);

      yield* Scope.close(scope, Exit.void);
      expect(yield* Fiber.join(subscriber)).toEqual([initial, replayed, ready]);
    }).pipe(Effect.provide(host));
  }).pipe(Effect.scoped),
);
