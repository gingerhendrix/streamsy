import { expect, it } from "@effect/vitest";
import { Array, Effect, Fiber, Layer, Schema, Stream } from "effect";
import { TestClock } from "effect/testing";
import { FetchHttpClient, HttpRouter } from "effect/http";
import { DurableState, MemoryStorage, StreamId, Streamsy, Frontier } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

class Notes extends Streamsy.json<Notes>()("RemoteSse/Notes", "notes", {
  schema: Schema.String,
}) {}

const note = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

class StateWriter extends Streamsy.state<StateWriter>()("RemoteSse/Writer", "state", {
  collections: { note, reflected: Frontier.collection },
}) {}

class StateReader extends Streamsy.state<StateReader>()("RemoteSse/Reader", "state", {
  collections: { note },
}) {}

const testHost = Effect.fn("RemoteSse.testHost")(function* (sseDeadlineMs?: number) {
  const edge = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        routes({ prefix: "/streams", sseDeadlineMs }).pipe(
          Layer.provideMerge(MemoryStorage.layerProtocol({ longPollTimeoutMs: 1500 })),
        ),
        { disableLogger: true },
      ),
    ),
    (acquired) => Effect.promise(() => acquired.dispose()),
  );

  const liveReads: URLSearchParams[] = [];

  const server = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve({
        port: 0,
        fetch: (request) => {
          const query = new URL(request.url).searchParams;

          if (query.has("live")) liveReads.push(query);

          return edge.handler(request);
        },
      }),
    ),
    (acquired) => Effect.promise(() => acquired.stop(true)),
  );

  return { baseUrl: new URL("/streams", server.url).href, liveReads };
});

for (const live of ["long-poll", "sse"] as const) {
  it.live(`${live} follows catch-up, live appends and a close-only batch`, () =>
    Effect.gen(function* () {
      const { baseUrl, liveReads } = yield* testHost();

      const layer = RemoteStreams.layer(Streamsy.group(Notes), { baseUrl, live }).pipe(
        Layer.provide(FetchHttpClient.layer),
      );

      yield* Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        const first = yield* notes.append(["catch-up"]);

        const expected = [
          { items: ["catch-up"], offset: first.offset, upToDate: true, closed: false },
        ];

        const batches = yield* notes.follow().pipe(
          Stream.tap((batch) =>
            Effect.gen(function* () {
              if (batch.offset === first.offset && !batch.closed) {
                const next = yield* notes.append(["live one", "live two"]);
                expected.push({
                  items: ["live one", "live two"],
                  offset: next.offset,
                  upToDate: true,
                  closed: false,
                });
              } else if (!batch.closed) {
                const closed = yield* notes.append([], { close: true });
                expected.push({
                  items: [],
                  offset: closed.offset,
                  upToDate: true,
                  closed: true,
                });
              }
            }),
          ),
          Stream.runCollect,
          Effect.timeout("5 seconds"),
        );

        expect(batches).toEqual(expected);
        expect(batches).toHaveLength(3);
        expect(Array.map(liveReads, (query) => query.get("live"))).toEqual(
          live === "sse" ? ["sse"] : ["long-poll", "long-poll"],
        );
      }).pipe(Effect.provideContext(yield* Layer.build(layer)));
    }),
  );

  it.live(`${live} follows a live page of only skipped State changes and advances its offset`, () =>
    Effect.gen(function* () {
      const { baseUrl, liveReads } = yield* testHost();

      const layer = Layer.mergeAll(
        RemoteStreams.layer(Streamsy.group(StateWriter), { baseUrl, live }),
        RemoteStreams.layer(Streamsy.group(StateReader), { baseUrl, live }),
      ).pipe(Layer.provide(FetchHttpClient.layer));

      yield* Effect.gen(function* () {
        const writer = (yield* StateWriter).singleton;
        const reader = (yield* StateReader).singleton;
        yield* writer.create();
        const address = StateWriter.address();

        const [initial] = DurableState.changes(address, [
          DurableState.upsert("note", { id: "first" }),
        ]);

        const [hidden] = DurableState.changes(address, [
          DurableState.upsert("reflected", { stream: "upstream", offset: ZERO_OFFSET }),
        ]);

        const [final] = DurableState.changes(address, [
          DurableState.upsert("note", { id: "last" }),
        ]);

        const first = yield* writer.append([initial]);

        const expected = [
          { items: [initial], offset: first.offset, upToDate: true, closed: false },
        ];

        const batches = yield* reader.follow().pipe(
          Stream.tap((batch) =>
            Effect.gen(function* () {
              if (batch.offset === first.offset) {
                const skipped = yield* writer.append([hidden]);
                expected.push({
                  items: [],
                  offset: skipped.offset,
                  upToDate: true,
                  closed: false,
                });
              } else if (!batch.closed) {
                const last = yield* writer.append([final], { close: true });
                expected.push({
                  items: [final],
                  offset: last.offset,
                  upToDate: true,
                  closed: true,
                });
              }
            }),
          ),
          Stream.runCollect,
          Effect.timeout("5 seconds"),
        );

        expect(batches).toEqual(expected);
        expect(batches).toHaveLength(3);
        expect(liveReads[0]?.get("offset")).toBe(first.offset);
      }).pipe(Effect.provideContext(yield* Layer.build(layer)));
    }),
  );
}

it.live("resumes follow at the last delivered offset after the SSE deadline", () =>
  Effect.gen(function* () {
    const { baseUrl, liveReads } = yield* testHost(120);

    const layer = RemoteStreams.layer(Streamsy.group(Notes), { baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    yield* Effect.gen(function* () {
      const notes = (yield* Notes).singleton;
      yield* notes.create();
      const first = yield* notes.append(["catch-up"]);
      const offsets = [first.offset];

      const batches = yield* notes.follow().pipe(
        Stream.tap((batch) =>
          Effect.gen(function* () {
            if (batch.offset === first.offset) {
              const next = yield* notes.append(["before deadline"]);
              offsets.push(next.offset);
            } else if (!batch.closed) {
              yield* Effect.sleep("200 millis");
              const last = yield* notes.append(["after deadline"], { close: true });
              offsets.push(last.offset);
            }
          }),
        ),
        Stream.runCollect,
        Effect.timeout("5 seconds"),
      );

      expect(Array.map(batches, ({ items }) => items)).toEqual([
        ["catch-up"],
        ["before deadline"],
        ["after deadline"],
      ]);
      expect(Array.map(batches, ({ offset }) => offset)).toEqual(offsets);
      expect(Array.map(liveReads, (query) => query.get("offset"))).toEqual(offsets.slice(0, 2));
      expect(liveReads[0]?.has("cursor")).toBe(false);
      expect(liveReads[1]?.get("cursor")).toBeTruthy();
    }).pipe(Effect.provideContext(yield* Layer.build(layer)));
  }),
);

it.live("overlapping same-stream reads each start at their requested offset", () =>
  Effect.gen(function* () {
    const { baseUrl, liveReads } = yield* testHost();

    const layer = RemoteStreams.layerProtocol({ baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    yield* Effect.gen(function* () {
      const id = StreamId.make("same");
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      const contentType = "application/octet-stream";
      const data = new Uint8Array([0, 255, 1]);
      yield* writer.create(id, { contentType });
      const { offset } = yield* writer.append(id, { contentType, data });
      const read = () => reader.readNext(id, { offset: ZERO_OFFSET });
      const results = yield* Effect.all([read(), read()], { concurrency: 2 });

      for (const result of results)
        expect(result).toMatchObject({ messages: [{ data }], nextOffset: offset, closed: false });

      expect(Array.map(liveReads, (query) => query.get("offset"))).toEqual([
        ZERO_OFFSET,
        ZERO_OFFSET,
      ]);
    }).pipe(Effect.provideContext(yield* Layer.build(layer)));
  }),
);

it.effect("returns a bodyless control and reconnects after thirty seconds without a caller", () =>
  Effect.gen(function* () {
    const { baseUrl, liveReads } = yield* testHost();

    const layer = RemoteStreams.layerProtocol({ baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    yield* Effect.gen(function* () {
      const id = StreamId.make("idle");
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      yield* writer.create(id, { contentType: "application/json" });
      const empty = yield* reader.readNext(id, { offset: ZERO_OFFSET });
      expect(empty).toEqual({
        contentType: "application/json",
        messages: [],
        nextOffset: ZERO_OFFSET,
        cursor: expect.any(String),
        upToDate: true,
        timedOut: true,
        closed: false,
      });

      yield* TestClock.adjust("30 seconds");
      const next = yield* reader.readNext(id, { offset: empty.nextOffset, cursor: empty.cursor });
      expect(next).toMatchObject({ messages: [], nextOffset: ZERO_OFFSET, timedOut: true });
      expect(liveReads).toHaveLength(2);
    }).pipe(Effect.provideContext(yield* Layer.build(layer)));
  }),
);

it.live('reads from "-1" on an empty stream wait on one connection until a message', () =>
  Effect.gen(function* () {
    const { baseUrl, liveReads } = yield* testHost();

    const layer = RemoteStreams.layerProtocol({ baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    yield* Effect.gen(function* () {
      const id = StreamId.make("empty");
      const contentType = "application/octet-stream";
      const data = new Uint8Array([1]);
      const writer = yield* StreamsWriter;
      const reader = yield* StreamsReader;
      yield* writer.create(id, { contentType });
      const empty = yield* reader.readNext(id, { offset: "-1" });
      expect(empty).toMatchObject({ messages: [], nextOffset: ZERO_OFFSET, upToDate: true });

      const waiting = yield* Effect.forkChild(
        reader.readNext(id, { offset: "-1", cursor: empty.cursor }),
      );

      yield* Effect.sleep("50 millis");
      const { offset } = yield* writer.append(id, { contentType, data });
      expect(yield* Fiber.join(waiting)).toMatchObject({
        messages: [{ data }],
        nextOffset: offset,
      });
      expect(liveReads).toHaveLength(1);

      // The connection is past the message now, so a read from the start needs a new one.
      const replay = yield* reader.readNext(id, { offset: "-1" });
      expect(replay).toMatchObject({ messages: [{ data }], nextOffset: offset });
      expect(liveReads).toHaveLength(2);
    }).pipe(Effect.provideContext(yield* Layer.build(layer)));
  }),
);

it.live("decodes text lines with the same messages as long-poll", () =>
  Effect.gen(function* () {
    const { baseUrl } = yield* testHost();

    const longPoll = RemoteStreams.layerProtocol({ baseUrl }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    const sse = RemoteStreams.layerProtocol({ baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    const id = StreamId.make("text");
    const input = { offset: ZERO_OFFSET };

    const expected = yield* Effect.gen(function* () {
      const contentType = "text/plain; charset=utf-8";
      const data = new TextEncoder().encode(" déjà vu\n  zweite Zeile\n");
      const writer = yield* StreamsWriter;
      yield* writer.create(id, { contentType });
      yield* writer.append(id, { contentType, data, close: true });

      return yield* (yield* StreamsReader).readNext(id, input);
    }).pipe(Effect.provideContext(yield* Layer.build(longPoll)));

    const result = yield* StreamsReader.use((reader) => reader.readNext(id, input)).pipe(
      Effect.provideContext(yield* Layer.build(sse)),
    );

    expect(result).toEqual(expected);
  }),
);

it.live("reports an SSE connection failure as a retryable transport fault", () =>
  Effect.gen(function* () {
    const host = yield* Effect.sync(() => Bun.serve({ port: 0, fetch: () => new Response(null) }));
    const baseUrl = new URL("/streams", host.url).href;
    yield* Effect.promise(() => host.stop(true));

    const layer = RemoteStreams.layerProtocol({ baseUrl, live: "sse" }).pipe(
      Layer.provide(FetchHttpClient.layer),
    );

    const fault = yield* StreamsReader.use((reader) =>
      reader.readNext(StreamId.make("gone"), { offset: ZERO_OFFSET }),
    ).pipe(Effect.flip, Effect.provideContext(yield* Layer.build(layer)));

    expect(fault).toMatchObject({ _tag: "TransportFault", reason: "request", isRetryable: true });
  }),
);
