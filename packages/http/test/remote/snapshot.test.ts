import { expect, it } from "@effect/vitest";
import { Effect, Layer } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse, HttpRouter } from "effect/http";
import { MemoryStorage, StreamId } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

const id = StreamId.make("rows/a");

/** A remote client of a server without snapshot sources. `queries` records each read's query. */
const remote = (options: Pick<RemoteStreams.Options, "snapshot">) =>
  Effect.gen(function* () {
    const queries: Array<string> = [];

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          routes({ prefix: "/ds" }).pipe(
            Layer.provideMerge(MemoryStorage.layerProtocol({ longPollTimeoutMs: 20 })),
          ),
          { disableLogger: true },
        ),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const client = HttpClient.make((request) =>
      Effect.gen(function* () {
        const web = yield* Effect.orDie(HttpClientRequest.toWeb(request));

        if (web.method === "GET") queries.push(new URL(web.url).search);

        return HttpClientResponse.fromWeb(request, yield* Effect.promise(() => edge.handler(web)));
      }),
    );

    const context = yield* Layer.build(
      RemoteStreams.layerProtocol({ baseUrl: "http://host/ds", ...options }).pipe(
        Layer.provide(Layer.succeed(HttpClient.HttpClient, client)),
      ),
    );

    return { context, queries };
  });

const scenario = Effect.gen(function* () {
  const writer = yield* StreamsWriter;
  const reader = yield* StreamsReader;
  yield* writer.create(id, {
    contentType: "application/json",
    initialData: new TextEncoder().encode('[{"n":1}]'),
  });
  const first = yield* reader.read(id);
  const next = yield* reader.readNext(id, { offset: "-1" });
  yield* reader.read(id, { offset: "-1" });
  yield* reader.read(id, { offset: first.nextOffset });
  yield* reader.read(id, { offset: "now" });

  return { first, next };
});

it.live("the snapshot option is on every read from the start, and only there", () =>
  Effect.gen(function* () {
    const { context, queries } = yield* remote({ snapshot: "materialized" });
    const { first, next } = yield* scenario.pipe(Effect.provideContext(context));
    const at = first.nextOffset;

    expect(queries).toEqual([
      "?offset=-1&snapshot=materialized",
      "?offset=-1&snapshot=materialized&live=long-poll",
      "?offset=-1&snapshot=materialized",
      `?offset=${at}`,
      "?offset=now",
    ]);

    // This server has no sources, so it ignores the parameter.
    expect(first.messages).toHaveLength(1);
    expect(next.messages).toEqual(first.messages);
  }),
);

it.live("without the option no read carries the parameter", () =>
  Effect.gen(function* () {
    const { context, queries } = yield* remote({});
    yield* scenario.pipe(Effect.provideContext(context));
    expect(queries).toHaveLength(5);

    for (const query of queries) expect(query).not.toContain("snapshot");
  }),
);
