/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host or a mock server. */
import { expect, it } from "@effect/vitest";
import { Effect, Layer, Schema } from "effect";
import { HttpClient, HttpClientResponse, HttpRouter } from "effect/http";
import { MemoryStorage, Offset, OffsetGone, StreamGone, StreamId } from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";

const id = StreamId.make("notes");

const offset = Offset.make("0000000000000002_0000000000000000");

const earliest = Offset.make("0000000000000005_0000000000000000");

const gone = new OffsetGone({ id, offset, earliest });

const layers = {
  "long-poll": RemoteStreams.layerProtocol({ baseUrl: "http://localhost/streams" }),
  sse: RemoteStreams.layerProtocol({ baseUrl: "http://localhost/streams", live: "sse" }),
};

/** The remote layer over `fetch`. */
const remote = (fetch: (request: Request) => Promise<Response>, live: keyof typeof layers) =>
  layers[live].pipe(
    Layer.provide(
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request, url) =>
          Effect.promise(() =>
            fetch(new Request(url.href, { method: request.method, headers: request.headers })),
          ).pipe(Effect.map((response) => HttpClientResponse.fromWeb(request, response))),
        ),
      ),
    ),
  );

const answers = (headers: Record<string, string>) => () =>
  Promise.resolve(new Response("Gone", { status: 410, headers }));

/** A server whose reader has lost the messages after `offset`. */
const trimmedHost = Effect.gen(function* () {
  const storage = MemoryStorage.layerProtocol();

  const reader = Layer.effect(
    StreamsReader,
    Effect.map(StreamsReader, (live) =>
      StreamsReader.of({
        ...live,
        read: (stream, options) =>
          options?.offset === offset ? Effect.fail(gone) : live.read(stream, options),
        readNext: (stream, options) =>
          options.offset === offset ? Effect.fail(gone) : live.readNext(stream, options),
      }),
    ),
  );

  const edge = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(
        routes({ prefix: "/streams" }).pipe(
          Layer.provideMerge(Layer.merge(storage, reader.pipe(Layer.provide(storage)))),
        ),
        { disableLogger: true },
      ),
    ),
    (acquired) => Effect.promise(() => acquired.dispose()),
  );

  yield* Effect.promise(() =>
    edge.handler(
      new Request("http://localhost/streams/notes", {
        method: "PUT",
        headers: { "content-type": "text/plain" },
        body: "left",
      }),
    ),
  );

  return edge;
});

it.live("the server answers OffsetGone with 410, stream-earliest-offset and no-store", () =>
  Effect.gen(function* () {
    const edge = yield* trimmedHost;

    for (const query of ["", "&live=long-poll"]) {
      const response = yield* Effect.promise(() =>
        edge.handler(new Request(`http://localhost/streams/notes?offset=${offset}${query}`)),
      );

      expect(response.status).toBe(410);
      expect(response.headers.get("stream-earliest-offset")).toBe(earliest);
      expect(response.headers.get("cache-control")).toBe("no-store");
      expect(response.headers.has("etag")).toBe(false);
    }
  }),
);

it.live("a deleted stream answers 410 without stream-earliest-offset", () =>
  Effect.gen(function* () {
    const edge = yield* trimmedHost;

    const fork = yield* Effect.promise(() =>
      edge.handler(
        new Request("http://localhost/streams/copy", {
          method: "PUT",
          headers: { "stream-forked-from": "/streams/notes" },
        }),
      ),
    );

    expect(fork.status).toBe(201);
    yield* Effect.promise(() =>
      edge.handler(new Request("http://localhost/streams/notes", { method: "DELETE" })),
    );

    const response = yield* Effect.promise(() =>
      edge.handler(new Request("http://localhost/streams/notes?offset=-1")),
    );

    expect(response.status).toBe(410);
    expect(response.headers.has("stream-earliest-offset")).toBe(false);

    const failure = yield* Effect.flatMap(StreamsReader, (reader) =>
      Effect.flip(reader.read(id)),
    ).pipe(Effect.provide(remote((request) => edge.handler(request), "long-poll")));

    expect(failure).toBeInstanceOf(StreamGone);
  }),
);

/** The failures of `read` and `readNext` at `offset`. */
const readers = Effect.gen(function* () {
  const reader = yield* StreamsReader;

  return {
    read: yield* Effect.flip(reader.read(id, { offset })),
    readNext: yield* Effect.flip(reader.readNext(id, { offset })),
  };
});

for (const live of ["long-poll", "sse"] as const) {
  it.live(`${live}: a 410 with stream-earliest-offset is OffsetGone on read and readNext`, () =>
    Effect.gen(function* () {
      const failures = yield* readers;

      for (const failure of [failures.read, failures.readNext]) {
        expect(failure).toBeInstanceOf(OffsetGone);
        expect(failure).toMatchObject({ id, offset, earliest });
      }
    }).pipe(Effect.provide(remote(answers({ "stream-earliest-offset": earliest }), live))),
  );

  it.live(`${live}: a 410 without stream-earliest-offset is StreamGone`, () =>
    Effect.gen(function* () {
      const failures = yield* readers;
      expect(failures.read).toBeInstanceOf(StreamGone);
      expect(failures.readNext).toBeInstanceOf(StreamGone);
    }).pipe(Effect.provide(remote(answers({}), live))),
  );

  for (const value of ["-1", "now", ""])
    it.live(`${live}: stream-earliest-offset "${value}" is a response fault`, () =>
      Effect.gen(function* () {
        const failures = yield* readers;

        for (const failure of [failures.read, failures.readNext])
          expect(failure).toMatchObject({
            _tag: "TransportFault",
            reason: "response",
            status: 410,
            isRetryable: false,
            message: `Invalid stream-earliest-offset header: ${value}`,
          });
      }).pipe(Effect.provide(remote(answers({ "stream-earliest-offset": value }), live))),
    );
}

it.live("a read from the start cannot lose its offset, so the header is a response fault", () =>
  Effect.gen(function* () {
    const reader = yield* StreamsReader;

    for (const attempt of [
      reader.read(id),
      reader.read(id, { offset: "-1" }),
      reader.readNext(id, { offset: "now" }),
    ])
      expect(yield* Effect.flip(attempt)).toMatchObject({
        _tag: "TransportFault",
        reason: "response",
        status: 410,
        isRetryable: false,
      });
  }).pipe(Effect.provide(remote(answers({ "stream-earliest-offset": earliest }), "long-poll"))),
);

it.live("OffsetGone crosses the HTTP boundary and a read from the start still works", () =>
  Effect.gen(function* () {
    const edge = yield* trimmedHost;

    yield* Effect.gen(function* () {
      const failures = yield* readers;
      expect(Schema.is(OffsetGone)(failures.read)).toBe(true);
      expect(failures.read).toMatchObject({ id, offset, earliest });
      expect(failures.readNext).toMatchObject({ id, offset, earliest });

      const page = yield* (yield* StreamsReader).read(id, { offset: "-1" });
      expect(page.messages).toHaveLength(1);
    }).pipe(Effect.provide(remote((request) => edge.handler(request), "long-poll")));
  }),
);

it.live("fork from -1 makes an empty child, and either spelling repeats the create", () =>
  Effect.gen(function* () {
    const edge = yield* trimmedHost;
    const zero = "0000000000000000_0000000000000000";

    const put = (forkOffset: string) =>
      Effect.promise(() =>
        edge.handler(
          new Request("http://localhost/streams/wire-child", {
            method: "PUT",
            headers: { "stream-forked-from": "/streams/notes", "stream-fork-offset": forkOffset },
          }),
        ),
      );

    const created = yield* put("-1");
    expect(created.status).toBe(201);
    expect(created.headers.get("stream-next-offset")).toBe(zero);
    expect((yield* put("-1")).status).toBe(200);
    expect((yield* put(zero)).status).toBe(200);
    expect((yield* put("now")).status).toBe(409);

    yield* Effect.gen(function* () {
      const writer = yield* StreamsWriter;
      const child = StreamId.make("remote-child");
      expect(yield* writer.fork(child, id, { forkOffset: "-1" })).toMatchObject({
        _tag: "Created",
        offset: zero,
      });
      expect((yield* writer.fork(child, id, { forkOffset: zero }))._tag).toBe("Exists");
      expect((yield* writer.fork(child, id, { forkOffset: "-1" }))._tag).toBe("Exists");
      expect((yield* (yield* StreamsReader).read(child)).messages).toEqual([]);
    }).pipe(Effect.provide(remote((request) => edge.handler(request), "long-poll")));
  }),
);
