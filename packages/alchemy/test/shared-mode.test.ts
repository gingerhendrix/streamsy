/* oxlint-disable effecttsgo/strict-effect-provide -- Each test program is its own entry point. */
import { routes as protocolRoutes } from "@streamsy/http/adapter";
import type { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { expect, it as baseIt } from "@effect/vitest";
import { Array, Effect, Layer, Option } from "effect";
import { HttpServerRequest } from "effect/http";
import { TestClock } from "effect/testing";
import { MemoryStorage } from "@streamsy/core";
import { AlarmSlot, Wakeup } from "@streamsy/cloudflare/portable";
import { objectHandlers, type ObjectHandlers } from "../src/cloudflare.ts";
import { fakeRuntime } from "./support/runtime.ts";

const request = (
  handlers: ObjectHandlers,
  path: string,
  method = "GET",
  headers: Record<string, string> = {},
) =>
  handlers.fetch.pipe(
    Effect.provideService(
      HttpServerRequest.HttpServerRequest,
      HttpServerRequest.fromWeb(new Request(`https://streams.test${path}`, { method, headers })),
    ),
  );

const shared = (runtime: ReturnType<typeof fakeRuntime>, wakeups: ReadonlyArray<Wakeup> = []) =>
  objectHandlers<StreamsReader | StreamsWriter>({
    app: protocolRoutes({ prefix: "/streams" }),
    layer: MemoryStorage.layerProtocol(),
    wakeups,
  }).pipe(Effect.provide(runtime.layer));

baseIt.effect("shared mode registers streamsy/wakeups and books stream expiry in its job", () =>
  Effect.gen(function* () {
    const runtime = fakeRuntime();
    const handlers = yield* shared(runtime);

    expect(runtime.names).toEqual(["streamsy/wakeups"]);
    expect((yield* request(handlers, "/streams/s", "PUT", { "stream-ttl": "5" })).status).toBe(201);
    expect(runtime.jobs.get("streamsy/wakeups:next")?.at).toBe(5000);

    yield* TestClock.setTime(5000);
    yield* handlers.alarm();
    expect((yield* request(handlers, "/streams/s", "HEAD")).status).toBe(404);
    expect(runtime.jobs.has("streamsy/wakeups:next")).toBe(false);
  }),
);

baseIt.effect("shared mode arms the job without a cursor, and the alarm runs the pass", () =>
  Effect.gen(function* () {
    const runtime = fakeRuntime();
    let due = Option.some(5000);
    let runs = 0;

    const handlers = yield* shared(runtime, [
      Wakeup.make({
        name: "app/deadline",
        next: Effect.sync(() => due),
        run: Effect.sync(() => {
          runs += 1;
          due = Option.none();
        }),
      }),
    ]);

    // The first request acquires the object, and acquisition reconciles.
    yield* request(handlers, "/streams/s", "HEAD");
    expect(runtime.jobs.get("streamsy/wakeups:next")).toEqual({
      at: 5000,
      payload: null,
      progress: undefined,
    });
    expect(Array.every(runtime.schedules, (entry) => entry.options.progress === undefined)).toBe(
      true,
    );

    expect(runs).toBe(0);

    yield* TestClock.setTime(5000);
    yield* handlers.alarm();
    expect(runs).toBe(1);
    expect(runtime.jobs.has("streamsy/wakeups:next")).toBe(false);
  }),
);

baseIt.effect("shared mode reads the job back as the current alarm", () =>
  Effect.gen(function* () {
    const runtime = fakeRuntime();

    const handlers = yield* shared(runtime, [
      Wakeup.make({ name: "app/probe", next: Effect.succeedSome(7000), run: Effect.void }),
    ]);

    yield* request(handlers, "/streams/s", "PUT");
    const booked = runtime.schedules.length;
    expect(runtime.jobs.get("streamsy/wakeups:next")?.at).toBe(7000);

    // The deadline is unchanged, so a reconcile that reads the job writes nothing.
    yield* request(handlers, "/streams/t", "PUT");
    expect(runtime.schedules.length).toBe(booked);
  }),
);

baseIt.effect("exclusive mode registers no callback and uses the given slot", () =>
  Effect.gen(function* () {
    const runtime = fakeRuntime();
    let armed = Option.none<number>();

    const handlers = yield* objectHandlers({
      app: protocolRoutes({ prefix: "/streams" }),
      layer: MemoryStorage.layerProtocol(),
      alarm: Layer.succeed(AlarmSlot, {
        current: Effect.sync(() => armed),
        arm: (at) =>
          Effect.sync(() => {
            armed = Option.some(at);
          }),
        clear: Effect.sync(() => {
          armed = Option.none();
        }),
      }),
      wakeups: [
        Wakeup.make({ name: "app/soon", next: Effect.succeedSome(3000), run: Effect.void }),
      ],
    }).pipe(Effect.provide(runtime.layer));

    yield* request(handlers, "/streams/s", "HEAD");
    expect(runtime.names).toEqual([]);
    expect(runtime.jobs.size).toBe(0);
    expect(armed).toEqual(Option.some(3000));
  }),
);
