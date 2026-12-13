// oxlint-disable effecttsgo/global-fetch, effecttsgo/global-fetch-in-effect -- Bun tests own the real local HTTP boundary and its teardown.
import { expect, it } from "@effect/vitest";
import { Array, Clock, Effect, Layer } from "effect";
import { FetchHttpClient, HttpRouter } from "effect/http";
import { MemoryStorage, StreamId } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

const id = StreamId.make("inputs/a");

const data = new TextEncoder().encode("a");

/** A server clock the test moves by hand, so a TTL renewal is visible as a later expiry. */
const serverClock = () => {
  const state = { now: 1780000000000 };

  const layer = Layer.effect(
    Clock.Clock,
    Effect.map(Clock.Clock, (live) => ({
      currentTimeMillis: Effect.sync(() => state.now),
      currentTimeMillisUnsafe: () => state.now,
      currentTimeNanos: live.currentTimeNanos,
      currentTimeNanosUnsafe: () => live.currentTimeNanosUnsafe(),
      monotonicTimeNanos: live.monotonicTimeNanos,
      monotonicTimeNanosUnsafe: () => live.monotonicTimeNanosUnsafe(),
      sleep: (duration) => live.sleep(duration),
    })),
  );

  return { state, layer };
};

/** The `touch` option each server read received, behind the HTTP routes. */
const recordingReader = (seen: Array<{ op: string; touch: boolean | undefined }>) =>
  Layer.effect(
    StreamsReader,
    Effect.map(StreamsReader, (reader) => ({
      head: reader.head,
      read: (streamId: StreamId, options?: Parameters<typeof reader.read>[1]) => {
        seen.push({ op: "read", touch: options?.touch });

        return reader.read(streamId, options);
      },
      readNext: (streamId: StreamId, options: Parameters<typeof reader.readNext>[1]) => {
        seen.push({ op: "readNext", touch: options.touch });

        return reader.readNext(streamId, options);
      },
    })),
  );

const testHost = Effect.fn("RemoteTouch.testHost")(function* () {
  const clock = serverClock();
  const seen: Array<{ op: string; touch: boolean | undefined }> = [];
  const headers: Array<string | null> = [];

  const storage = MemoryStorage.layerProtocol({ longPollTimeoutMs: 20 }).pipe(
    Layer.provideMerge(clock.layer),
  );

  const edge = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        routes({ prefix: "/streams" }).pipe(
          // The recording reader is merged last, so request handlers see it in place of the memory one.
          Layer.provideMerge(
            Layer.merge(storage, recordingReader(seen).pipe(Layer.provide(storage))),
          ),
        ),
        { disableLogger: true },
      ),
    ),
    (acquired) => Effect.promise(() => acquired.dispose()),
  );

  const server = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve({
        port: 0,
        fetch: (request) => {
          if (request.method === "GET") headers.push(request.headers.get("stream-touch"));

          return edge.handler(request);
        },
      }),
    ),
    (acquired) => Effect.promise(() => acquired.stop(true)),
  );

  return { baseUrl: new URL("/streams", server.url).href, clock: clock.state, seen, headers };
});

for (const live of ["long-poll", "sse"] as const) {
  it.live(`${live}: touch false crosses the wire as Stream-Touch and reaches the reader`, () =>
    Effect.gen(function* () {
      const host = yield* testHost();

      const remote = RemoteStreams.layerProtocol({ baseUrl: host.baseUrl, live }).pipe(
        Layer.provide(FetchHttpClient.layer),
      );

      yield* Effect.gen(function* () {
        const writer = yield* StreamsWriter;
        const reader = yield* StreamsReader;
        yield* writer.create(id, { contentType: "text/plain" });
        yield* writer.append(id, { data, contentType: "text/plain" });

        yield* reader.read(id, { touch: false });
        yield* reader.readNext(id, { offset: "-1", touch: false });
        expect(host.headers).toEqual(["false", "false"]);
        expect(Array.every(host.seen, (read) => read.touch === false)).toBe(true);
        expect(Array.map(host.seen, (read) => read.op)).toContain("readNext");

        host.seen.length = 0;
        host.headers.length = 0;
        yield* reader.read(id);
        yield* reader.readNext(id, { offset: "-1" });
        expect(host.headers).toEqual([null, null]);
        expect(Array.every(host.seen, (read) => read.touch === undefined)).toBe(true);
      }).pipe(Effect.provideContext(yield* Layer.build(remote)));
    }),
  );
}

it.live("a remote read with touch false leaves the sliding TTL to run out", () =>
  Effect.gen(function* () {
    const host = yield* testHost();

    const remote = RemoteStreams.layerProtocol({ baseUrl: host.baseUrl }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const renewed = StreamId.make("inputs/renewed");
      yield* writer.create(id, { contentType: "text/plain", ttlSeconds: 10 });
      yield* writer.create(renewed, { contentType: "text/plain", ttlSeconds: 10 });

      host.clock.now += 6_000;
      yield* reader.read(id, { touch: false });
      yield* reader.read(renewed);

      // Created at 0 with 10 s: the observed stream ends at 10 s, the renewed one at 16 s.
      host.clock.now += 6_000;
      expect((yield* Effect.flip(reader.head(id)))._tag).toBe("StreamNotFound");
      expect((yield* reader.head(renewed)).contentType).toBe("text/plain");
    }).pipe(Effect.provideContext(yield* Layer.build(remote)));
  }),
);

it.live("a preflight allows the Stream-Touch header", () =>
  Effect.gen(function* () {
    const host = yield* testHost();

    const response = yield* Effect.promise(() =>
      fetch(`${host.baseUrl}/inputs/a`, {
        method: "OPTIONS",
        headers: {
          origin: "https://app.example.com",
          "access-control-request-method": "GET",
          "access-control-request-headers": "stream-touch",
        },
      }),
    );

    expect(response.status).toBe(204);
    expect(response.headers.get("access-control-allow-headers")).toContain("Stream-Touch");
  }),
);
