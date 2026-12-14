/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns the input and can instrument its wire service. */
import { expect, it } from "@effect/vitest";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { Cause, Deferred, Effect, Exit, Fiber, Scope, Stream } from "effect";
import { Shop } from "../circuit/support/shop.ts";
import { awaitMatch, createShop, liveOrders, params, putOrder } from "./support.ts";

// How `caughtUp` ends when the reader ends before it reaches its startup tails (VW-2 11f).
const inputHost = MemoryStorage.layer(Streamsy.group(Shop));

it.live("fails caughtUp with HistoryUnavailable when a removed input ends the reader", () =>
  Effect.gen(function* () {
    yield* createShop;
    const first = yield* putOrder(1);
    const shop = yield* Shop;
    const letHeadRun = yield* Deferred.make<void>();
    const captured = yield* Deferred.make<void>();
    const letReadRun = yield* Deferred.make<void>();

    const live = yield* liveOrders.open(params).pipe(
      Effect.provideService(Shop, {
        ...shop,
        wire: {
          ...shop.wire,
          head: (id) =>
            Deferred.await(letHeadRun).pipe(
              Effect.andThen(shop.wire.head(id)),
              Effect.tap(() => Deferred.succeed(captured, undefined)),
            ),
          read: (id, options) =>
            options?.offset === first.offset
              ? Deferred.await(letReadRun).pipe(Effect.andThen(shop.wire.read(id, options)))
              : shop.wire.read(id, options),
        },
      }),
    );

    yield* awaitMatch(live.snapshot, ({ offsets }) => offsets[Shop.key] === first.offset);
    yield* putOrder(2);

    const ready = yield* live.caughtUp.pipe(
      Effect.flip,
      Effect.forkScoped({ startImmediately: true }),
    );

    // The tails are captured after the second write, then the input goes before the reader
    // reads past the first.
    yield* Deferred.succeed(letHeadRun, undefined);
    yield* Deferred.await(captured);
    yield* shop.at(params).remove();
    yield* Deferred.succeed(letReadRun, undefined);

    const lost = {
      _tag: "ProjectionFault",
      phase: "load",
      reason: { _tag: "HistoryUnavailable" },
    };

    expect(yield* Fiber.join(ready)).toMatchObject(lost);

    const last = yield* live.snapshot;
    expect(last).toMatchObject({ caughtUp: false, offsets: { [Shop.key]: first.offset } });

    // The snapshot stream still ends without a failure.
    expect((yield* live.snapshots.pipe(Stream.runCollect)).at(-1)).toBe(last);

    // A waiter that starts after the reader ended fails the same way.
    expect(yield* live.caughtUp.pipe(Effect.flip)).toMatchObject(lost);
  }).pipe(Effect.provide(inputHost)),
);

it.live("interrupts a caughtUp waiter outside the reader scope when that scope closes", () =>
  Effect.gen(function* () {
    yield* createShop;
    yield* putOrder(1);
    const shop = yield* Shop;
    const entered = yield* Deferred.make<void>();
    const scope = yield* Scope.fork(yield* Effect.scope);

    const live = yield* liveOrders.open(params).pipe(
      Scope.provide(scope),
      Effect.provideService(Shop, {
        ...shop,
        wire: {
          ...shop.wire,
          read: () => Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never)),
        },
      }),
    );

    yield* Deferred.await(entered);
    const ready = yield* live.caughtUp.pipe(Effect.forkScoped({ startImmediately: true }));
    yield* Scope.close(scope, Exit.void);

    const exit = yield* Fiber.await(ready);
    expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);

    const late = yield* live.caughtUp.pipe(Effect.exit);
    expect(Exit.isFailure(late) && Cause.hasInterruptsOnly(late.cause)).toBe(true);
  }).pipe(Effect.provide(inputHost)),
);
