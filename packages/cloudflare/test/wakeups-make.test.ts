import { expect, it } from "@effect/vitest";
import type { DurableObjectStorage } from "@cloudflare/workers-types";
import { Array, Clock, Effect, Exit, Option, Scope } from "effect";
import { AlarmSlot, type AlarmStorage } from "../src/alarm.ts";
import { Wakeup, Wakeups } from "../src/wakeup.ts";

// The platform storage satisfies the structural type.
const platform = (storage: DurableObjectStorage): AlarmStorage => storage;

interface StoredAlarm {
  alarm: number | null;
}

const fakeStorage = () => {
  const state: StoredAlarm = { alarm: null };

  const storage: AlarmStorage = {
    getAlarm: () => Promise.resolve(state.alarm),
    setAlarm: (at) => {
      state.alarm = at;

      return Promise.resolve();
    },
    deleteAlarm: () => {
      state.alarm = null;

      return Promise.resolve();
    },
  };

  return { state, storage };
};

/** A hand-written Durable Object class with one app wakeup and no StreamsyObject. */
class LeaseObject {
  deadline: Option.Option<number> = Option.some(1);
  runs = 0;
  readonly #scope = Scope.makeUnsafe();
  readonly #scheduler: Promise<{
    readonly alarm: Effect.Effect<void>;
    readonly wakeups: Wakeups["Service"];
  }>;

  constructor(storage: AlarmStorage) {
    const lease = Wakeup.make({
      name: "app/lease",
      next: Effect.sync(() => this.deadline),
      run: Effect.sync(() => {
        this.runs += 1;
        this.deadline = Option.none();
      }),
    });

    this.#scheduler = Effect.runPromise(
      Wakeups.make([lease]).pipe(
        // oxlint-disable-next-line effecttsgo/strict-effect-provide -- The class constructor is the entry point of a hand-written Durable Object.
        Effect.provide(AlarmSlot.native(storage)),
        Effect.provideService(Scope.Scope, this.#scope),
      ),
    );
  }

  get scheduler() {
    return Effect.promise(() => this.#scheduler);
  }

  alarm() {
    return Effect.flatMap(this.scheduler, (scheduler) => scheduler.alarm);
  }

  close() {
    return Scope.close(this.#scope, Exit.void);
  }
}

it.live("Wakeups.make runs app wakeups over the native slot without StreamsyObject", () =>
  Effect.gen(function* () {
    expect(platform).toBeTypeOf("function");
    const { state, storage } = fakeStorage();
    const object = new LeaseObject(storage);
    const { wakeups } = yield* object.scheduler;

    // Acquisition arms the slot for the due lease.
    expect(state.alarm).not.toBeNull();

    // No built-in wakeup is added.
    const status = yield* wakeups.status;
    expect(Array.map(status, ({ name }) => name)).toEqual(["app/lease"]);

    yield* object.alarm();
    expect(object.runs).toBe(1);
    // Nothing is due, so the pass clears the alarm.
    expect(state.alarm).toBeNull();

    object.deadline = Option.some((yield* Clock.currentTimeMillis) + 60_000);
    yield* wakeups.reconcile;
    expect(state.alarm).toBe(object.deadline.pipe(Option.getOrThrow));

    yield* object.close();
  }),
);
