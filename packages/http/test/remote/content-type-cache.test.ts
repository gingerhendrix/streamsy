// oxlint-disable effecttsgo/global-fetch, effecttsgo/global-fetch-in-effect -- Bun tests own the real local HTTP boundary and its teardown.
import { expect, it } from "@effect/vitest";
import { Effect, Layer } from "effect";
import { FetchHttpClient, HttpRouter } from "effect/http";
import { MemoryStorage, StreamId } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

const id = StreamId.make("feeds/a");

/** A Streamsy server that records the method of every request it receives. */
const testHost = Effect.fn("RemoteContentType.testHost")(function* () {
  const methods: Array<string> = [];

  const edge = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        routes({ prefix: "/streams" }).pipe(
          Layer.provideMerge(MemoryStorage.layerProtocol({ longPollTimeoutMs: 20 })),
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
          methods.push(request.method);

          return edge.handler(request);
        },
      }),
    ),
    (acquired) => Effect.promise(() => acquired.stop(true)),
  );

  return { baseUrl: new URL("/streams", server.url).href, methods };
});

const remote = (baseUrl: string) =>
  Layer.build(RemoteStreams.layerProtocol({ baseUrl }).pipe(Layer.provide(FetchHttpClient.layer)));

it.live("an idle long poll sends no HEAD once the content type is known", () =>
  Effect.gen(function* () {
    const host = yield* testHost();

    yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const created = yield* writer.create(id, { contentType: "text/plain" });
      host.methods.length = 0;

      const first = yield* reader.readNext(id, { offset: created.offset });
      const second = yield* reader.readNext(id, { offset: first.nextOffset });

      expect([first.timedOut, second.timedOut]).toEqual([true, true]);
      expect([first.contentType, second.contentType]).toEqual(["text/plain", "text/plain"]);
      expect(host.methods).toEqual(["GET", "GET"]);
    }).pipe(Effect.provideContext(yield* remote(host.baseUrl)));
  }),
);

it.live("an idle long poll asks HEAD once when nothing is known about the stream", () =>
  Effect.gen(function* () {
    const host = yield* testHost();

    const tail = yield* Effect.gen(function* () {
      const created = yield* (yield* StreamsWriter).create(id, { contentType: "text/plain" });

      return created.offset;
    }).pipe(Effect.provideContext(yield* remote(host.baseUrl)));

    yield* Effect.gen(function* () {
      const reader = yield* StreamsReader;
      host.methods.length = 0;

      const first = yield* reader.readNext(id, { offset: tail });
      yield* reader.readNext(id, { offset: first.nextOffset });

      expect(first.contentType).toBe("text/plain");
      expect(host.methods).toEqual(["GET", "HEAD", "GET"]);
    }).pipe(Effect.provideContext(yield* remote(host.baseUrl)));
  }),
);

it.live("a removed stream forgets its content type", () =>
  Effect.gen(function* () {
    const host = yield* testHost();
    const other = yield* remote(host.baseUrl);

    yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      yield* writer.create(id, { contentType: "text/plain" });
      yield* writer.remove(id);

      const recreated = yield* Effect.gen(function* () {
        return yield* (yield* StreamsWriter).create(id, { contentType: "application/json" });
      }).pipe(Effect.provideContext(other));

      host.methods.length = 0;

      const next = yield* reader.readNext(id, { offset: recreated.offset });

      expect(next.contentType).toBe("application/json");
      expect(host.methods).toEqual(["GET", "HEAD"]);
    }).pipe(Effect.provideContext(yield* remote(host.baseUrl)));
  }),
);
