// oxlint-disable effecttsgo/global-fetch -- Bun tests own the real local HTTP boundary and its teardown.
/**
 * A compacted stream over HTTP: the remote writer cannot compact, a reader below the compact
 * gets `410`, a read from the start gets the snapshot, and a fork gets a 409.
 */
import { expect, it } from "@effect/vitest";
import { Effect, Layer } from "effect";
import { FetchHttpClient, HttpRouter } from "effect/http";
import { MemoryStorage, StreamId } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

const id = StreamId.make("state/a");

const contentType = "application/json";

const change = (count: number) =>
  new TextEncoder().encode(
    JSON.stringify([
      { type: "issue", key: "a", value: { count }, headers: { operation: "upsert" } },
    ]),
  );

it.live("a remote compact is NotSupported, and a fork of a compacted stream conflicts", () =>
  Effect.gen(function* () {
    const local = yield* Layer.build(MemoryStorage.layerProtocol());
    const requests: Array<string> = [];

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          routes({ prefix: "/streams" }).pipe(Layer.provideMerge(Layer.succeedContext(local))),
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
            requests.push(request.method);

            return edge.handler(request);
          },
        }),
      ),
      (acquired) => Effect.promise(() => acquired.stop(true)),
    );

    const remote = yield* Layer.build(
      RemoteStreams.layerProtocol({ baseUrl: new URL("/streams", server.url).href }).pipe(
        Layer.provide(FetchHttpClient.layer),
      ),
    );

    const { below, offset } = yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      yield* writer.create(id, { contentType });
      const first = yield* writer.append(id, { data: change(1), contentType });
      const appended = yield* writer.append(id, { data: change(2), contentType });
      requests.length = 0;
      expect(yield* Effect.flip(writer.compact(id, { through: appended.offset }))).toMatchObject({
        _tag: "NotSupported",
        id,
        feature: "compact",
      });
      expect(requests).toEqual([]);

      return { below: first.offset, offset: appended.offset };
    }).pipe(Effect.provideContext(remote));

    const removed = yield* Effect.flatMap(StreamsWriter, (writer) =>
      writer.compact(id, { through: offset }),
    ).pipe(Effect.provideContext(local));

    expect(removed).toEqual({ removed: 2 });

    yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const read = yield* reader.read(id, { offset: "-1" });
      expect(read.nextOffset).toBe(offset);
      // `snapshot-start`, the row and `snapshot-end`.
      expect(read.messages).toHaveLength(3);

      // A State compact sets the trim point like a trim (`REF-sg4su2`).
      const gone = yield* Effect.flip(reader.read(id, { offset: below }));
      expect(gone).toMatchObject({ _tag: "OffsetGone", id, offset: below });
      expect(gone._tag === "OffsetGone" && gone.earliest < offset).toBe(true);

      const response = yield* Effect.promise(() =>
        // oxlint-disable-next-line effecttsgo/global-fetch-in-effect -- The raw status and header are what the test checks.
        fetch(new URL(`/streams/${id}?offset=${below}`, server.url)),
      );

      expect(response.status).toBe(410);
      expect(response.headers.get("stream-earliest-offset")).toBe(
        gone._tag === "OffsetGone" ? gone.earliest : undefined,
      );

      expect(yield* Effect.flip(writer.fork(StreamId.make("state/fork"), id))).toMatchObject({
        _tag: "CreateConflict",
      });
      expect(requests.at(-1)).toBe("PUT");
    }).pipe(Effect.provideContext(remote));
  }),
);
