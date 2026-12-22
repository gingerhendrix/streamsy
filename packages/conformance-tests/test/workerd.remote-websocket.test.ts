/* oxlint-disable effecttsgo/async-function, effecttsgo/global-date, effecttsgo/strict-effect-provide -- Each vitest case is an entry point that runs one Effect program against real workerd sockets. */
/**
 * `RemoteStreams` with `live: "websocket"` against the workerd live worker:
 * the Effect client over real `streamsy-live.v1` sockets.
 */
import { dirname, resolve as resolvePath } from "node:path";
import { fileURLToPath } from "node:url";
import { Array, Effect, Fiber, Layer, Option, Predicate, Queue, Schema, Stream } from "effect";
import { FetchHttpClient, HttpClient, type HttpClientRequest } from "effect/http";
import { Socket } from "effect/socket";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { DurableState, StreamId, Streamsy } from "@streamsy/core";
import { StreamsReader } from "@streamsy/core/protocol";
import { RemoteStreams } from "@streamsy/http";

const workerPath = resolvePath(
  dirname(fileURLToPath(import.meta.url)),
  "../dist/live-worker/worker.js",
);

let miniflare: Miniflare;

let origin = "";

class Notes extends Streamsy.json<Notes>()("RemoteWebSocket/Notes", "notes", {
  schema: Schema.String,
}) {}

const note = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

class Board extends Streamsy.state<Board>()("RemoteWebSocket/Board", "board", {
  collections: { note },
}) {}

const group = Streamsy.group(Notes, Board);

let counter = 0;

/** A fresh first path segment per call, so each test uses its own object. */
const unique = (name: string) => `${name}-${Date.now()}-${(counter += 1)}`;

/** What the client sent: socket URLs and the `live` mode of each HTTP read. */
interface Traffic {
  readonly sockets: Array<string>;
  readonly live: Array<string>;
}

const liveParam = (request: HttpClientRequest.HttpClientRequest) =>
  Array.findFirst(request.urlParams.params, ([key]) => key === "live").pipe(
    Option.map(([, value]) => (Predicate.isString(value) ? value : "")),
    Option.getOrUndefined,
  );

/** The remote layer under `prefix`, with the global constructor and a traffic log. */
const client = (prefix: string, traffic: Traffic = { sockets: [], live: [] }) => {
  const http = Layer.effect(
    HttpClient.HttpClient,
    Effect.map(
      HttpClient.HttpClient,
      HttpClient.tapRequest((request) =>
        Effect.sync(() => {
          const live = liveParam(request);

          if (live !== undefined) traffic.live.push(live);
        }),
      ),
    ),
  ).pipe(Layer.provide(FetchHttpClient.layer));

  const sockets = Layer.effect(
    Socket.WebSocketConstructor,
    Effect.map(Socket.WebSocketConstructor, (construct) => (url, options) => {
      traffic.sockets.push(url);

      return construct(url, options);
    }),
  ).pipe(Layer.provide(Socket.layerWebSocketConstructorGlobal));

  const options = { baseUrl: `${origin}${prefix}`, live: "websocket" } as const;

  // The stream classes, and the protocol reader for tests that call readNext directly.
  return Layer.merge(
    RemoteStreams.layer(group, options),
    RemoteStreams.layerProtocol(options),
  ).pipe(Layer.provide([http, sockets]));
};

/** A request to the worker's `/__test/*` routes. */
const testRoute = (path: string) =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;
    const response = yield* http.post(`${origin}${path}`);

    return yield* response.json;
  }).pipe(Effect.provide(FetchHttpClient.layer));

const ObjectState = Schema.Struct({ instance: Schema.String });

const objectState = (stream: string) =>
  testRoute(`/__test/state?stream=${stream}`).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(ObjectState)),
  );

/** A message over the `/small` object's 64-byte caps. */
const big = (tag: string) => `${tag}:${"x".repeat(100)}`;

/** Follows `notes` to its close, appending on each batch as the SSE test does. */
const followToClose = Effect.gen(function* () {
  const notes = (yield* Notes).singleton;
  yield* notes.create();
  const first = yield* notes.append(["catch-up"]);

  const expected = [{ items: ["catch-up"], offset: first.offset, upToDate: true, closed: false }];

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
          expected.push({ items: [], offset: closed.offset, upToDate: true, closed: true });
        }
      }),
    ),
    Stream.runCollect,
    Effect.timeout("10 seconds"),
  );

  return { batches, expected };
});

describe("RemoteStreams live: websocket on the workerd live worker", () => {
  beforeAll(async () => {
    if (!(await Bun.file(workerPath).exists()))
      throw new Error("Missing live worker; run bun run build:worker first");

    miniflare = new Miniflare({
      scriptPath: workerPath,
      modules: true,
      compatibilityDate: "2026-07-30",
      compatibilityFlags: ["nodejs_compat"],
      host: "127.0.0.1",
      port: 0,
      cf: false,
      durableObjects: {
        LIVE: { className: "LiveObject", useSQLite: true },
        SMALL: { className: "SmallObject", useSQLite: true },
        PLAIN: { className: "PlainObject", useSQLite: true },
      },
    });

    origin = (await miniflare.ready).origin;
  });

  afterAll(() => miniflare?.dispose());

  test("1. follows catch-up, live appends and a close-only batch over the socket", async () => {
    const traffic: Traffic = { sockets: [], live: [] };

    const { batches, expected } = await Effect.runPromise(
      followToClose.pipe(Effect.provide(client(`/${unique("r1")}`, traffic))),
    );

    expect(batches).toEqual(expected);
    expect(batches).toHaveLength(3);
    expect(traffic.live).toEqual([]);
    expect(traffic.sockets.length).toBeGreaterThan(0);
    expect(traffic.sockets[0]).toMatch(/^ws:.*live=websocket/);
  });

  test("1b. a trim past an open socket ends the follower with OffsetGone", async () => {
    const prefix = `/${unique("r1b")}`;

    const failure = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        yield* notes.append(["one"]);

        return yield* notes.follow().pipe(
          // The first batch holds the socket open at the tail. The trim then passes it.
          Stream.tap(() => testRoute(`${prefix}/notes/append-and-trim`)),
          Stream.runDrain,
          Effect.flip,
          Effect.timeout("10 seconds"),
        );
      }).pipe(Effect.provide(client(prefix))),
    );

    expect(failure).toMatchObject({ _tag: "OffsetGone" });
  });

  test("2. Streams.follow on a State stream yields a live change", async () => {
    const changes = await Effect.runPromise(
      Effect.gen(function* () {
        const board = (yield* Board).singleton;
        yield* board.create();
        const address = Board.address();

        const [first] = DurableState.changes(address, [DurableState.upsert("note", { id: "a" })]);
        const [second] = DurableState.changes(address, [DurableState.upsert("note", { id: "b" })]);
        yield* board.append([first]);
        let appended = false;

        return yield* board.follow().pipe(
          // After the catch-up batch, the second change arrives as a live append.
          Stream.tap((batch) =>
            Effect.suspend(() => {
              if (appended || batch.items.length === 0) return Effect.void;
              appended = true;

              return board.append([second]);
            }),
          ),
          Stream.flatMap((batch) => Stream.fromIterable(batch.items)),
          Stream.take(2),
          Stream.runCollect,
          Effect.timeout("10 seconds"),
        );
      }).pipe(Effect.provide(client(`/${unique("r2")}`))),
    );

    expect(changes).toMatchObject([{ value: { id: "a" } }, { value: { id: "b" } }]);
  });

  test("3. resumes from its offset after close 1012", async () => {
    const prefix = unique("r3");

    const items = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        const seen = yield* Queue.unbounded<string>();

        const follower = yield* notes.follow({ offset: "now" }).pipe(
          Stream.runForEach((batch) => Queue.offerAll(seen, batch.items)),
          Effect.forkChild,
        );

        // The connect control has no items, so give the follow time to park on the socket.
        yield* Effect.sleep("500 millis");
        yield* testRoute(`/__test/attachments?stream=${prefix}/notes&v=0`);
        yield* notes.append(["a"]);
        yield* notes.append(["b"]);
        yield* notes.append(["c"]);

        const got = yield* Queue.takeN(seen, 3).pipe(Effect.timeout("10 seconds"));
        yield* Effect.sleep("300 millis");
        const extra = yield* Queue.size(seen);
        yield* Fiber.interrupt(follower);

        return { got, extra };
      }).pipe(Effect.provide(client(`/${prefix}`))),
    );

    expect(items.got).toEqual(["a", "b", "c"]);
    expect(items.extra).toBe(0);
  });

  test("4. falls back to long-poll on a host that answers 426", async () => {
    const traffic: Traffic = { sockets: [], live: [] };

    const { batches, expected } = await Effect.runPromise(
      followToClose.pipe(Effect.provide(client(`/plain/${unique("r4")}`, traffic))),
    );

    expect(batches).toEqual(expected);
    expect(traffic.sockets).toHaveLength(1);
    expect(traffic.live.length).toBeGreaterThan(0);
    expect(new Set(traffic.live)).toEqual(new Set(["long-poll"]));
  });

  test("5. close 4100 continues over HTTP and yields every message once", async () => {
    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        yield* notes.append([big("one")]);

        // A connect from -1 is over the catch-up cap: the server sends the marker and 4100.
        const reader = yield* StreamsReader;
        const page = yield* reader.readNext(StreamId.make("notes"), { offset: "-1" });

        const items = yield* notes.follow().pipe(
          Stream.tap((batch) =>
            batch.items.includes(big("one")) ? notes.append([big("two")]) : Effect.void,
          ),
          Stream.flatMap((batch) => Stream.fromIterable(batch.items)),
          Stream.take(2),
          Stream.runCollect,
          Effect.timeout("10 seconds"),
        );

        return { page, items };
      }).pipe(Effect.provide(client(`/small/${unique("r5")}`))),
    );

    expect(result.page.messages).toHaveLength(1);
    expect(result.items).toEqual([big("one"), big("two")]);
  });

  test("6. a waiting read fails with StreamNotFound or StreamGone after a delete", async () => {
    const error = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        const reader = yield* StreamsReader;
        const id = StreamId.make("notes");
        const tail = yield* reader.readNext(id, { offset: "now" });

        const waiting = yield* reader
          .readNext(id, { offset: tail.nextOffset, cursor: tail.cursor })
          .pipe(Effect.flip, Effect.forkChild);

        yield* Effect.sleep("200 millis");
        yield* notes.remove();

        return yield* Fiber.join(waiting).pipe(Effect.timeout("10 seconds"));
      }).pipe(Effect.provide(client(`/${unique("r6")}`))),
    );

    expect(["StreamNotFound", "StreamGone"]).toContain(error._tag);
  });

  test('6b. reads from "-1" on an empty stream wait on one socket', async () => {
    const traffic: Traffic = { sockets: [], live: [] };

    const page = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        const reader = yield* StreamsReader;
        const id = StreamId.make("notes");
        const empty = yield* reader.readNext(id, { offset: "-1" });

        const waiting = yield* reader
          .readNext(id, { offset: "-1", cursor: empty.cursor })
          .pipe(Effect.forkChild);

        yield* Effect.sleep("200 millis");
        yield* notes.append(["first"]);

        return yield* Fiber.join(waiting).pipe(Effect.timeout("10 seconds"));
      }).pipe(Effect.provide(client(`/${unique("r6b")}`, traffic))),
    );

    expect(page.messages).toHaveLength(1);
    expect(traffic.sockets).toHaveLength(1);
    expect(traffic.live).toEqual([]);
  });

  // Slow: workerd's idle timer is outside the test clock, so this waits in real time.
  // The 35 s park passes the client's 25 s frame deadline, so only a `pong` keeps the socket.
  test("7. an object hibernates under a parked Effect follow, which still yields the next append on the same socket", async () => {
    const prefix = unique("r7");
    const traffic: Traffic = { sockets: [], live: [] };

    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const notes = (yield* Notes).singleton;
        yield* notes.create();
        const seen = yield* Queue.unbounded<string>();

        const follower = yield* notes.follow({ offset: "now" }).pipe(
          Stream.runForEach((batch) => Queue.offerAll(seen, batch.items)),
          Effect.forkChild,
        );

        yield* Effect.sleep("500 millis");
        const before = yield* objectState(`${prefix}/notes`);
        yield* Effect.sleep("35 seconds");
        yield* notes.append(["after"]);

        const item = yield* Queue.take(seen).pipe(Effect.timeout("10 seconds"));
        const after = yield* objectState(`${prefix}/notes`);
        yield* Fiber.interrupt(follower);

        return { item, before: before.instance, after: after.instance };
      }).pipe(Effect.provide(client(`/${prefix}`, traffic))),
    );

    expect(result.item).toBe("after");
    expect(result.after).not.toBe(result.before);
    expect(traffic.sockets).toHaveLength(1);
    expect(traffic.live).toEqual([]);
  }, 80_000);
});
