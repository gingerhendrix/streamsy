/**
 * The Durable Object host over a fake storage, a fake connector layer and a fake scheduler
 * with one alarm. Each test runs `resume`, `start`, `stop` and the alarm as the object's
 * hooks would. `test/workerd/object.test.ts` runs the host under the real `Wakeups`.
 */
import { expect, it } from "@effect/vitest";
import {
  Array,
  Clock,
  Context,
  Deferred,
  Exit,
  Effect,
  Fiber,
  Layer,
  Option,
  type Schema,
  Scope,
  Stream,
  Tracer,
} from "effect";
import { TestClock } from "effect/testing";
import { CdcHost } from "../../src/cloudflare.ts";
import { layerWith, makeWith } from "../../src/cloudflare/host.ts";
import { PostgresFault } from "../../src/errors.ts";
import { initialStatus, Service, type Failure, type Status } from "../../src/run.ts";
import { options, storage as memoryStorage } from "../support/fixtures.ts";

const key = "postgres-cdc/host";

/** The object's one alarm, which the fake scheduler writes. */
interface Slot {
  alarm: number | null;
}

/** The storage of one object. It outlives the instances that `makeHost` builds over it. */
const makeStorage = () => {
  const values = new Map<string, Schema.Json>();
  const slot: Slot = { alarm: null };

  const storage: CdcHost.HostStorage = {
    get: (name) => Promise.resolve(values.get(name)),
    put: (name, value) => {
      values.set(name, value);

      return Promise.resolve();
    },
  };

  return { storage, values, slot, alarm: () => slot.alarm };
};

/**
 * A scheduler with the one wakeup, as `Wakeups` runs it: the alarm is the wakeup's next
 * deadline, and a pass runs the wakeup when it is due, then reconciles.
 */
const schedule = (wakeup: CdcHost.Wakeup, slot: Slot) =>
  Effect.gen(function* () {
    const reconcile = Effect.map(wakeup.next, (next) => {
      slot.alarm = Option.getOrNull(next);
    });

    yield* wakeup.bind({ reconcile });
    yield* reconcile;

    const alarm = Effect.gen(function* () {
      const next = yield* wakeup.next;

      if (Option.isSome(next) && next.value <= (yield* Clock.currentTimeMillis)) yield* wakeup.run;
      yield* reconcile;
    });

    return { alarm };
  });

/** A connector layer that counts its builds and closes, with a status the test sets. */
const makeConnector = () => {
  const counts = { built: 0, closed: 0 };
  let status: Status = { ...initialStatus, state: "streaming", generation: Option.some(1) };

  const layer = Layer.effect(
    Service,
    Effect.gen(function* () {
      counts.built++;
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          counts.closed++;
        }),
      );

      return Service.of({
        status: Effect.sync(() => status),
        changes: Stream.empty,
        await: Effect.never,
      });
    }),
  );

  return {
    layer,
    counts,
    set: (next: Status) => {
      status = next;
    },
  };
};

/** One object instance: the host, and the alarm of its scheduler. */
const makeHost = (
  object: ReturnType<typeof makeStorage>,
  connector: Layer.Layer<Service, PostgresFault>,
  version?: string,
  dropSlot: Effect.Effect<"dropped" | "absent", PostgresFault> = Effect.die(
    new Error("unexpected slot drop"),
  ),
) =>
  Effect.gen(function* () {
    const host = yield* makeWith(
      { storage: object.storage, alarmEvery: "1 minute", version },
      { connector, dropSlot },
    );

    const { alarm } = yield* schedule(host.wakeup, object.slot);

    return Object.assign(host, { alarm });
  });

/** Let forked fibers run: the connector fiber, and the host's watch over it. */
const settle = Effect.yieldNow.pipe(Effect.repeat({ times: 20 }));

it.effect("start sets the flag, arms the alarm and builds the connector once", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    expect(yield* host.status).toMatchObject({ running: false, state: "stopped", alarmAt: null });
    yield* TestClock.setTime(1000);
    yield* host.start;
    yield* host.start;

    expect(connector.counts).toEqual({ built: 1, closed: 0 });
    expect(object.alarm()).toBe(61_000);
    expect(object.values.get(key)).toEqual({
      running: true,
      lastStart: { at: 1000, reason: "start" },
    });
    expect(yield* host.status).toEqual({
      running: true,
      state: "streaming",
      generation: 1,
      lsn: null,
      failure: null,
      instance: { startedAt: 0, uptimeMillis: 1000, version: null },
      lastStart: { at: 1000, reason: "start" },
      alarmAt: 61_000,
    });
  }),
);

it.effect("a new instance resumes when the flag is set, and not when it is clear", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const idle = yield* makeHost(object, connector.layer);

    yield* idle.resume;
    expect(connector.counts.built).toBe(0);
    expect(object.alarm()).toBeNull();

    yield* idle.start;
    yield* TestClock.setTime(5000);
    // A deploy or an eviction: a new instance over the same storage.
    const next = yield* makeHost(object, connector.layer, "v2");

    yield* next.resume;
    expect(connector.counts.built).toBe(2);
    expect(yield* next.status).toMatchObject({
      running: true,
      state: "streaming",
      instance: { startedAt: 5000, uptimeMillis: 0, version: "v2" },
      lastStart: { at: 5000, reason: "resume" },
    });
  }),
);

it.effect("the watchdog starts a missing connector and arms the next alarm", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();

    yield* (yield* makeHost(object, connector.layer)).start;
    // A new instance whose constructor did not resume, for example after a failed build.
    const host = yield* makeHost(object, connector.layer);

    yield* TestClock.setTime(60_000);
    yield* host.alarm;
    expect(connector.counts.built).toBe(2);
    expect(object.alarm()).toBe(120_000);
    expect(yield* host.status).toMatchObject({ lastStart: { at: 60_000, reason: "alarm" } });

    // With a connector running, the alarm only arms the next alarm.
    yield* TestClock.setTime(120_000);
    yield* host.alarm;
    expect(connector.counts.built).toBe(2);
    expect(object.alarm()).toBe(180_000);
    expect(yield* host.status).toMatchObject({ lastStart: { at: 60_000, reason: "alarm" } });
  }),
);

it.effect("stop clears the flag and the alarm, closes the connector and keeps the slot", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    yield* host.start;
    expect(yield* host.stop()).toEqual({ slot: "kept" });
    expect(connector.counts).toEqual({ built: 1, closed: 1 });
    expect(object.alarm()).toBeNull();
    expect(yield* host.status).toMatchObject({
      running: false,
      state: "stopped",
      lastStart: { at: 0, reason: "start" },
    });

    // An alarm that was already due does nothing after a stop.
    yield* host.alarm;
    expect(connector.counts.built).toBe(1);
    expect(object.alarm()).toBeNull();
  }),
);

it.effect("stop with dropSlot closes the connector, then drops the slot", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const fault = new PostgresFault({ operation: "connect", message: "down", isRetryable: false });

    const results: ReadonlyArray<Effect.Effect<"dropped" | "absent", PostgresFault>> = [
      Effect.succeed("dropped"),
      Effect.succeed("absent"),
      Effect.fail(fault),
    ];

    // Each drop records how many connectors were closed when it ran.
    const closedAtDrop: globalThis.Array<number> = [];

    const drop = Effect.suspend(() => {
      closedAtDrop.push(connector.counts.closed);

      return results[closedAtDrop.length - 1] ?? Effect.die(new Error("too many drops"));
    });

    const host = yield* makeHost(object, connector.layer, undefined, drop);

    yield* host.start;
    expect(yield* host.stop({ dropSlot: true })).toEqual({ slot: "dropped" });
    expect(closedAtDrop).toEqual([1]);
    expect(yield* host.status).toMatchObject({ running: false, state: "stopped", alarmAt: null });

    yield* host.start;
    expect(yield* host.stop({ dropSlot: true })).toEqual({ slot: "absent" });

    yield* host.start;
    expect(yield* Effect.flip(host.stop({ dropSlot: true }))).toBe(fault);
    expect(closedAtDrop).toEqual([1, 2, 3]);
    // The connector is stopped before the drop fails, so a second `stop` can try again.
    expect(yield* host.status).toMatchObject({ running: false, state: "stopped", alarmAt: null });
    expect(connector.counts).toEqual({ built: 3, closed: 3 });

    // Without `dropSlot`, `stop` keeps the slot and runs no drop.
    yield* host.start;
    expect(yield* host.stop({ dropSlot: false })).toEqual({ slot: "kept" });
    expect(closedAtDrop).toHaveLength(3);
  }),
);

it.effect("two members called together run one at a time", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const gate = yield* Deferred.make<void>();

    // The build waits for the test, as a slow connection would.
    const slow = Layer.unwrap(Effect.as(Deferred.await(gate), connector.layer));

    const host = yield* makeHost(object, slow);
    const starting = yield* Effect.forkChild(host.start);

    yield* settle;
    const stopping = yield* Effect.forkChild(host.stop());

    yield* settle;
    // `stop` waits for `start`: it has not cleared the flag or the alarm.
    expect(object.values.get(key)).toEqual({ running: true, lastStart: null });
    expect(object.alarm()).toBe(60_000);

    yield* Deferred.succeed(gate, undefined);
    yield* Fiber.join(starting);
    expect(yield* Fiber.join(stopping)).toEqual({ slot: "kept" });
    // `stop` ran after the build, so it closed the connector that `start` built.
    expect(connector.counts).toEqual({ built: 1, closed: 1 });
    expect(yield* host.status).toMatchObject({ running: false, state: "stopped", alarmAt: null });
  }),
);

it.effect("a second start at a later time does not move the alarm", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    yield* TestClock.setTime(1000);
    yield* host.start;
    expect(object.alarm()).toBe(61_000);

    yield* TestClock.adjust("30 seconds");
    yield* host.start;
    expect(object.alarm()).toBe(61_000);
    expect(connector.counts).toEqual({ built: 1, closed: 0 });
    expect(yield* host.status).toMatchObject({ lastStart: { at: 1000, reason: "start" } });
  }),
);

it.effect("a failed build leaves the flag set, and the watchdog tries again", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    let fail = true;

    const flaky = Layer.unwrap(
      Effect.suspend(() =>
        fail
          ? Effect.fail(
              new PostgresFault({ operation: "connect", message: "down", isRetryable: true }),
            )
          : Effect.succeed(connector.layer),
      ),
    );

    const host = yield* makeHost(object, flaky);

    yield* host.start;
    expect(yield* host.status).toMatchObject({ running: true, state: "stopped", lastStart: null });
    expect(object.alarm()).toBe(60_000);

    fail = false;
    yield* TestClock.setTime(60_000);
    yield* host.alarm;
    expect(yield* host.status).toMatchObject({
      running: true,
      state: "streaming",
      lastStart: { at: 60_000, reason: "alarm" },
    });
  }),
);

it.effect("start restarts a failed connector, and the watchdog does not", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    yield* host.start;
    connector.set({ ...initialStatus, state: "failed" });
    yield* TestClock.setTime(60_000);
    yield* host.alarm;
    expect(connector.counts).toEqual({ built: 1, closed: 0 });
    expect(yield* host.status).toMatchObject({ running: true, state: "failed" });

    yield* host.start;
    expect(connector.counts).toEqual({ built: 2, closed: 1 });
  }),
);

it.effect(
  "a connector fiber that dies reports failed, start rebuilds it, and the watchdog does not",
  () =>
    Effect.gen(function* () {
      const object = makeStorage();
      const counts = { built: 0, closed: 0 };

      // The status stays `streaming`: the connector records only typed failures.
      const dying = Layer.effect(
        Service,
        Effect.gen(function* () {
          const build = ++counts.built;
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              counts.closed++;
            }),
          );

          return Service.of({
            status: Effect.succeed({
              ...initialStatus,
              state: "streaming",
              generation: Option.some(1),
            }),
            changes: Stream.empty,
            await: build === 1 ? Effect.die(new Error("connector defect")) : Effect.never,
          });
        }),
      );

      const host = yield* makeHost(object, dying);

      yield* TestClock.setTime(1000);
      yield* host.start;
      yield* settle;
      expect(yield* host.status).toMatchObject({
        running: true,
        state: "failed",
        failure: { at: 1000, isRetryable: false, tag: "Defect", message: "connector defect" },
      });

      yield* TestClock.setTime(61_000);
      yield* host.alarm;
      yield* settle;
      expect(counts).toEqual({ built: 1, closed: 0 });
      expect(yield* host.status).toMatchObject({ state: "failed" });

      yield* host.start;
      yield* settle;
      expect(counts).toEqual({ built: 2, closed: 1 });
      expect(yield* host.status).toMatchObject({ state: "streaming", failure: null });
    }),
);

it.effect("a bad connector option reports failed with the RangeError message", () =>
  Effect.gen(function* () {
    const object = makeStorage();

    // `PostgresCdc.layer` builds, then its fiber dies on the option. Nothing connects.
    const host = yield* CdcHost.make({
      storage: object.storage,
      connector: { ...options, pageSize: 0 },
      storageLayer: memoryStorage,
    });

    yield* host.start;
    yield* settle;
    expect(yield* host.status).toMatchObject({
      running: true,
      state: "failed",
      failure: { tag: "Defect", message: "pageSize must be an integer from 1 to 100000" },
    });
  }),
);

it.effect("an interrupted start closes the connector it was building", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const counts = { opened: 0, closed: 0 };

    // The build opens a resource, then waits for a gate that only the second build finds open.
    let open = false;

    const slow = Layer.unwrap(
      Effect.gen(function* () {
        counts.opened++;
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            counts.closed++;
          }),
        );

        if (!open) return yield* Effect.never;

        return connector.layer;
      }),
    );

    const host = yield* makeHost(object, slow);
    const starting = yield* Effect.forkChild(host.start);

    yield* settle;
    yield* Fiber.interrupt(starting);
    expect(counts).toEqual({ opened: 1, closed: 1 });
    expect(yield* host.status).toMatchObject({ running: true, state: "stopped" });

    open = true;
    yield* host.start;
    expect(counts).toEqual({ opened: 2, closed: 1 });
    expect(yield* host.status).toMatchObject({ state: "streaming" });
  }),
);

it.effect("a value in storage that is not a host record reads as stopped", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();

    object.values.set(key, { running: "yes" });
    const host = yield* makeHost(object, connector.layer);

    yield* host.resume;
    expect(connector.counts.built).toBe(0);
    expect(yield* host.status).toMatchObject({ running: false, lastStart: null });
  }),
);

const retrying = (
  tag: "PostgresFault" | "StorageFault",
  message: string,
  sqlState?: string,
): Status => {
  const failure: Failure = { at: 0, isRetryable: true, tag, message };

  return {
    ...initialStatus,
    state: "retrying",
    failure: Option.some(sqlState === undefined ? failure : { ...failure, sqlState }),
  };
};

it.effect("a retried SQLSTATE 55006 reports waiting-for-slot", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    const reported = (status: Status) =>
      Effect.gen(function* () {
        connector.set(status);

        return (yield* host.status).state;
      });

    yield* host.start;
    const inUse = retrying("PostgresFault", 'replication slot "app_slot" is active', "55006");
    expect(yield* reported(inUse)).toBe("waiting-for-slot");
    expect(yield* reported(retrying("PostgresFault", "Connection terminated", "08006"))).toBe(
      "retrying",
    );
    expect(yield* reported(retrying("PostgresFault", "Connection terminated"))).toBe("retrying");
    // The host reads the field, not the message.
    expect(yield* reported(retrying("PostgresFault", "slot in use (SQLSTATE 55006)"))).toBe(
      "retrying",
    );
    // Only a Postgres failure carries a SQLSTATE.
    expect(yield* reported(retrying("StorageFault", "busy", "55006"))).toBe("retrying");
    expect(yield* reported({ ...inUse, state: "failed" })).toBe("failed");
    expect(yield* reported({ ...initialStatus, state: "streaming" })).toBe("streaming");
  }),
);

it.effect("each member runs in its own span", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const names: globalThis.Array<string> = [];

    const tracer = Tracer.make({
      span: (span) => {
        names.push(span.name);

        return new Tracer.NativeSpan(span);
      },
    });

    const host = yield* makeHost(object, connector.layer);

    yield* Effect.gen(function* () {
      yield* host.resume;
      yield* host.start;
      yield* TestClock.setTime(60_000);
      yield* host.alarm;
      yield* host.status;
      yield* host.stop();
    }).pipe(Effect.withTracer(tracer));

    expect(Array.filter(names, (name) => name.startsWith("CdcHost."))).toEqual([
      "CdcHost.resume",
      "CdcHost.start",
      "CdcHost.wakeup",
      "CdcHost.status",
      "CdcHost.stop",
    ]);
  }),
);

it.effect("the wakeup is named after the key, and is due only while the flag is set", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const host = yield* makeHost(object, connector.layer);

    expect(host.wakeup.name).toBe("streamsy/postgres-cdc/postgres-cdc/host");
    expect(yield* host.wakeup.next).toEqual(Option.none());
    yield* host.start;
    expect(yield* host.wakeup.next).toEqual(Option.some(60_000));
    yield* host.stop();
    expect(yield* host.wakeup.next).toEqual(Option.none());

    // A run after a stop starts nothing.
    yield* host.wakeup.run;
    expect(connector.counts).toEqual({ built: 1, closed: 1 });
  }),
);

it.effect("without a scheduler, start runs the connector and reports no watchdog", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();

    const host = yield* makeWith(
      { storage: object.storage },
      { connector: connector.layer, dropSlot: Effect.succeed("absent") },
    );

    yield* host.start;
    expect(connector.counts.built).toBe(1);
    expect(yield* host.status).toMatchObject({ running: true, state: "streaming", alarmAt: null });
  }),
);

it.effect("CdcHost.layer resumes when it builds and closes the connector with its scope", () =>
  Effect.gen(function* () {
    const object = makeStorage();
    const connector = makeConnector();
    const parts = { connector: connector.layer, dropSlot: Effect.succeed("absent" as const) };

    // Set the flag through a first instance, as `POST /start` did before an eviction.
    yield* (yield* makeWith({ storage: object.storage }, parts)).start;
    expect(connector.counts).toEqual({ built: 1, closed: 0 });

    const scope = yield* Scope.make();

    const context = yield* Layer.buildWithScope(
      layerWith({ storage: object.storage }, parts),
      scope,
    );

    const host = Context.get(context, CdcHost.Host);

    expect(connector.counts).toEqual({ built: 2, closed: 0 });
    expect(yield* host.status).toMatchObject({ lastStart: { reason: "resume" } });
    expect(yield* CdcHost.wakeup.pipe(Effect.provide(context))).toBe(host.wakeup);

    yield* Scope.close(scope, Exit.void);
    expect(connector.counts).toEqual({ built: 2, closed: 1 });
    // Closing the scope is not a stop: the flag stays set for the next instance.
    expect(object.values.get(key)).toMatchObject({ running: true });
  }),
);
