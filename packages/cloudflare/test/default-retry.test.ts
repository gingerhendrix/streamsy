import { expect, layer } from "@effect/vitest";
import { Effect, Layer, Option, Random, Stream } from "effect";
import { TestClock } from "effect/testing";
import type { StorageOwner } from "@streamsy/core";
import { storageLayer, storageOf } from "./support/storage-owner.ts";
import { AlarmSlot } from "../src/alarm.ts";
import { makeWakeups } from "../src/object-runtime.ts";
import type { WakeupHost } from "../src/wakeup.ts";

const idleStorage = storageOf({
  capabilities: { fork: "chain", atomicScope: "store", wake: "push", expiryIndex: "indexed" },
  record: () => Effect.succeedNone,
  messages: () => Effect.succeed([]),
  producer: () => Effect.succeedNone,
  mutate: () => Effect.die("unused"),
  changes: () => Stream.empty,
  committed: Effect.die("unexpected committed subscription"),
  nextExpiry: Effect.succeedNone,
});

/** A random source that always returns `value`, so jitter is deterministic. */
const fixedRandom = (value: number): Random.Random => ({
  nextDoubleUnsafe: () => value,
  nextIntUnsafe: () => 0,
});

/**
 * Fails a wakeup that has no `retry` option `failures` times, and returns the delay the
 * default schedule chose after each failure.
 */
const defaultDelays = (failures: number) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(0);
    const context = yield* Effect.context<StorageOwner | AlarmSlot>();
    const hosts: Array<WakeupHost> = [];

    const scheduler = yield* makeWakeups(context, [
      {
        name: "default-retry",
        next: Effect.succeedSome(0),
        run: Effect.fail("offline"),
        bind: (bound) =>
          Effect.sync(() => {
            hosts.push(bound);
          }),
      },
    ]);

    const host = hosts[0];

    if (host === undefined) return yield* Effect.die("the wakeup was not bound");

    const delays: Array<number> = [];
    let now = 0;

    for (let attempt = 0; attempt < failures; attempt++) {
      yield* scheduler.alarm;
      const { retryAt } = yield* host.state;
      const at = Option.getOrThrow(retryAt);
      delays.push(at - now);
      yield* TestClock.setTime(at);
      now = at;
    }

    return delays;
  }).pipe(Effect.ensuring(TestClock.setTime(0)));

layer(
  Layer.mergeAll(
    storageLayer(idleStorage),
    Layer.succeed(AlarmSlot, {
      current: Effect.succeedNone,
      arm: () => Effect.void,
      clear: Effect.void,
    }),
  ),
)((it) => {
  it.effect("the default retry schedule jitters each delay between 0.8 and 1.2 times", () =>
    Effect.gen(function* () {
      const low = yield* defaultDelays(3).pipe(
        Effect.provideService(Random.Random, fixedRandom(0)),
      );

      const high = yield* defaultDelays(3).pipe(
        Effect.provideService(Random.Random, fixedRandom(0.5)),
      );

      // Without jitter the delays are 1 s, 2 s and 4 s whatever the random source returns.
      expect(low).toEqual([800, 1_600, 3_200]);
      expect(high).toEqual([1_000, 2_000, 4_000]);
    }),
  );

  it.effect("the default retry schedule keeps its 1 hour cap after jitter", () =>
    Effect.gen(function* () {
      const delays = yield* defaultDelays(16).pipe(
        Effect.provideService(Random.Random, fixedRandom(0.99)),
      );

      // 2^15 s is far past the cap, so the last delays sit at the cap.
      expect(Math.max(...delays)).toBe(3_600_000);
      expect(delays.at(-1)).toBe(3_600_000);
    }),
  );
});
