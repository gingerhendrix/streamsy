import { expect, it } from "@effect/vitest";
import { Array, Cause, Context, Effect, Exit, Fiber, Layer, Predicate } from "effect";
import { TestClock } from "effect/testing";
import { HttpClient, HttpClientResponse } from "effect/http";
import { Socket } from "effect/socket";
import { Offset, StreamId, type ReadNextOptions, type StartOffset } from "@streamsy/core";
import { StreamsReader } from "@streamsy/core/protocol";
import { RemoteStreams } from "../../src/index.ts";
import { requests } from "../../src/remote/request.ts";

const id = StreamId.make("notes");

const baseUrl = "http://localhost/streams";

const encoder = new TextEncoder();

type Listener = (event: Socket.WebSocketEvent) => void;

type EventType = "open" | "message" | "error" | "close";

/** A scripted `WebSocketLike`. The test plays the server. */
class FakeSocket implements Socket.WebSocketLike {
  readyState = 0;
  readonly sent: Array<string | Uint8Array> = [];
  closedWith: number | undefined;
  /** Answer each `ping` with `pong`, as the Cloudflare runtime does. */
  autoPong = false;
  readonly #listeners = new Map<EventType, Set<Listener>>();

  constructor(
    readonly url: string,
    readonly options: Socket.WebSocketConstructorOptions | undefined,
  ) {}

  addEventListener(type: EventType, listener: Listener) {
    const set = this.#listeners.get(type) ?? new Set();
    set.add(listener);
    this.#listeners.set(type, set);
  }

  removeEventListener(type: EventType, listener: Listener) {
    this.#listeners.get(type)?.delete(listener);
  }

  listening(type: EventType) {
    return (this.#listeners.get(type)?.size ?? 0) > 0;
  }

  #emit(type: EventType, event: Socket.WebSocketEvent) {
    for (const listener of this.#listeners.get(type) ?? []) listener(event);
  }

  close(code?: number) {
    this.closedWith ??= code;
    this.readyState = 3;
  }

  send(data: string | Uint8Array) {
    this.sent.push(data);

    if (this.autoPong && data === "ping") this.text("pong");
  }

  // The server side.

  open() {
    this.readyState = 1;
    this.#emit("open", {});
  }

  text(data: string) {
    this.#emit("message", { data });
  }

  binary(data: Uint8Array) {
    this.#emit("message", { data: data.slice().buffer });
  }

  /** A message whose data is neither text nor bytes, which makes the decoder throw. */
  malformed() {
    this.#emit("message", { data: null });
  }

  serverClose(code: number) {
    this.readyState = 3;
    this.#emit("close", { code });
  }

  /** A refused upgrade: the client sees an error and a close, never `open`. */
  refuse() {
    this.readyState = 3;
    this.#emit("error", {});
    this.#emit("close", { code: 1006 });
  }
}

const openFrame = (contentType = "application/json") =>
  JSON.stringify({
    type: "open",
    protocol: "streamsy-live.v1",
    contentType,
    streamNextOffset: "0000_0001",
  });

interface Control {
  readonly streamNextOffset: string;
  readonly streamCursor?: string;
  readonly upToDate?: boolean;
  readonly streamClosed?: boolean;
}

const control = (fields: Control) => JSON.stringify({ type: "control", ...fields });

/** One batch: a `data` frame when there are items, then the `control`. */
const batch = (socket: FakeSocket, offset: string, items?: ReadonlyArray<number>) => {
  if (items !== undefined) socket.binary(encoder.encode(JSON.stringify(items)));
  socket.text(control({ streamNextOffset: offset, streamCursor: `c-${offset}`, upToDate: true }));
};

/** Lets forked fibers and socket callbacks run until `ready` holds. */
const until = (ready: () => boolean) =>
  Effect.gen(function* () {
    let turns = 0;

    while (!ready()) {
      if ((turns += 1) > 500) return yield* Effect.die(new Error("condition not reached"));
      yield* Effect.yieldNow;
    }

    return turns;
  });

interface Setup {
  readonly headers?: Readonly<Record<string, string>>;
  readonly http?: (url: URL) => Response;
  readonly construct?: Socket.WebSocketConstructor["Service"];
}

const harness = Effect.fn("SocketTest.harness")(function* (setup: Setup = {}) {
  const sockets: Array<FakeSocket> = [];
  const calls: Array<URL> = [];

  const construct: Socket.WebSocketConstructor["Service"] =
    setup.construct ??
    ((url, options) => {
      const socket = new FakeSocket(url, options);
      sockets.push(socket);

      return socket;
    });

  const http = HttpClient.make((request) =>
    Effect.sync(() => {
      const url = new URL(request.url);

      for (const [key, value] of request.urlParams.params)
        url.searchParams.set(key, Predicate.isString(value) ? value : "");

      calls.push(url);

      return HttpClientResponse.fromWeb(
        request,
        setup.http?.(url) ?? new Response("no stub", { status: 500 }),
      );
    }),
  );

  const layer = RemoteStreams.layerProtocol({
    baseUrl,
    live: "websocket",
    headers: setup.headers,
  }).pipe(
    Layer.provide(Layer.succeed(HttpClient.HttpClient, http)),
    Layer.provide(Layer.succeed(Socket.WebSocketConstructor, construct)),
  );

  const reader = Context.get(yield* Layer.build(layer), StreamsReader);

  const readNext = (input: ReadNextOptions) => reader.readNext(id, input);

  /** Waits for socket `index` to listen, opens it, and sends `open`. */
  const accept = (index: number, contentType?: string) =>
    Effect.gen(function* () {
      yield* until(() => sockets[index]?.listening("open") === true);
      const socket = sockets[index];

      if (socket === undefined) return yield* Effect.die(new Error("no socket"));
      socket.open();
      socket.text(openFrame(contentType));

      return socket;
    });

  /** Starts a read, waits for socket `index` and opens it. */
  const connect = (input: ReadNextOptions, index: number) =>
    Effect.gen(function* () {
      const fiber = yield* Effect.forkChild(readNext(input));
      const socket = yield* accept(index);

      return { fiber, socket };
    });

  return { sockets, calls, readNext, accept, connect };
});

const longPollPage = (offset: string, body = "[1]") =>
  new Response(body, {
    status: 200,
    headers: {
      "content-type": "application/json",
      "stream-next-offset": offset,
      "stream-cursor": "lp",
      "stream-up-to-date": "true",
    },
  });

/** The tail that a server reports for a stream with no messages. */
const EMPTY = Offset.make("0000_0000");

const O1 = Offset.make("0000_0001");

const O2 = Offset.make("0000_0002");

const O3 = Offset.make("0000_0003");

it.effect("1. opens a ws: URL with the offset, live=websocket, cursor and the subprotocol", () =>
  Effect.gen(function* () {
    const { sockets, calls, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1", cursor: "abc" }, 0);
    batch(socket, O1);

    const first = yield* Fiber.join(fiber);

    expect(first).toMatchObject({ nextOffset: O1, timedOut: true, upToDate: true });
    expect(sockets[0]?.url).toBe(
      "ws://localhost/streams/notes?offset=-1&live=websocket&cursor=abc",
    );
    expect(sockets[0]?.options).toBe("streamsy-live.v1");
    expect(calls).toEqual([]);
    expect(requests({ baseUrl: "https://example.com/s" }).socketUrl("a/b", { offset: "now" })).toBe(
      "wss://example.com/s/a/b?offset=now&live=websocket",
    );
  }).pipe(Effect.scoped),
);

it.effect("5. batches sent before a close arrive before the fault", () =>
  Effect.gen(function* () {
    const { readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, O1, [1]);
    batch(socket, O2, [2]);
    socket.serverClose(1011);

    expect(yield* Fiber.join(fiber)).toMatchObject({ nextOffset: O1 });
    expect(yield* readNext({ offset: O1 })).toMatchObject({ nextOffset: O2 });

    const error = yield* Effect.flip(readNext({ offset: O2 }));

    expect(error).toMatchObject({ _tag: "TransportFault", reason: "request", isRetryable: true });
  }).pipe(Effect.scoped),
);

it.effect("6. a read at the socket's offset reuses it, another offset or cursor reopens", () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const first = yield* connect({ offset: "-1" }, 0);
    batch(first.socket, O1);
    yield* Fiber.join(first.fiber);

    const reuse = yield* Effect.forkChild(readNext({ offset: O1, cursor: `c-${O1}` }));
    yield* until(() => sockets.length === 1);
    batch(first.socket, O2, [1]);
    expect(yield* Fiber.join(reuse)).toMatchObject({ nextOffset: O2 });
    expect(sockets).toHaveLength(1);

    const other = yield* connect({ offset: O1 }, 1);
    batch(other.socket, O2);
    yield* Fiber.join(other.fiber);
    expect(sockets[0]?.closedWith).toBe(1000);

    const cursor = yield* connect({ offset: O2, cursor: "different" }, 2);
    batch(cursor.socket, O2);
    yield* Fiber.join(cursor.fiber);
    expect(sockets).toHaveLength(3);
  }).pipe(Effect.scoped),
);

const closes = [
  [1000, "TransportFault", true],
  [1006, "TransportFault", true],
  [1011, "TransportFault", true],
  [1012, "TransportFault", true],
  [3000, "TransportFault", true],
  [4400, "TransportFault", false],
  [4404, "StreamNotFound", false],
  [4410, "StreamGone", false],
] as const;

for (const [code, tag, retryable] of closes)
  it.effect(`7. close ${code} fails the waiting read with ${tag}`, () =>
    Effect.gen(function* () {
      const { readNext, connect } = yield* harness();
      const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
      batch(socket, O1);
      yield* Fiber.join(fiber);

      const waiting = yield* Effect.forkChild(Effect.flip(readNext({ offset: O1 })));
      yield* Effect.yieldNow;
      socket.serverClose(code);

      const error = yield* Fiber.join(waiting);

      expect(error).toMatchObject({ _tag: tag });
      expect("isRetryable" in error ? error.isRetryable : false).toBe(retryable);

      if ("status" in error) expect(error.status).toBeUndefined();
    }).pipe(Effect.scoped),
  );

it.effect("8. an interrupted read keeps the socket and loses no batch", () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, O1);
    yield* Fiber.join(fiber);

    const parked = yield* Effect.forkChild(readNext({ offset: O1 }));
    yield* Effect.yieldNow;
    yield* Fiber.interrupt(parked);
    batch(socket, O2, [7]);

    const next = yield* readNext({ offset: O1 });

    expect(next).toMatchObject({ nextOffset: O2, timedOut: false });
    expect(next.messages).toHaveLength(1);
    expect(sockets).toHaveLength(1);
    expect(socket.closedWith).toBeUndefined();
  }).pipe(Effect.scoped),
);

it.effect("9. pings every 15 s, and returns a local timed-out result at 30 s", () =>
  Effect.gen(function* () {
    const { readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    socket.autoPong = true;
    batch(socket, O1);
    yield* Fiber.join(fiber);

    const waiting = yield* Effect.forkChild(readNext({ offset: O1, cursor: `c-${O1}` }));
    yield* TestClock.adjust("15 seconds");
    expect(socket.sent).toEqual(["ping"]);
    yield* TestClock.adjust("15 seconds");

    const result = yield* Fiber.join(waiting);

    expect(result).toEqual({
      contentType: "application/json",
      messages: [],
      timedOut: true,
      nextOffset: O1,
      cursor: `c-${O1}`,
      upToDate: true,
      closed: false,
    });
    expect(socket.sent).toEqual(["ping", "ping"]);
    expect(socket.closedWith).toBeUndefined();
  }).pipe(Effect.scoped),
);

it.effect("10. a socket without pong fails the waiting read at 25 s", () =>
  Effect.gen(function* () {
    const { readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, O1);
    yield* Fiber.join(fiber);

    const waiting = yield* Effect.forkChild(Effect.flip(readNext({ offset: O1 })));
    yield* TestClock.adjust("24 seconds");
    expect(waiting.pollUnsafe()).toBeUndefined();
    yield* TestClock.adjust("1 second");

    const error = yield* Fiber.join(waiting);

    expect(error).toMatchObject({ _tag: "TransportFault", reason: "request", isRetryable: true });
  }).pipe(Effect.scoped),
);

it.effect("11. a slow caller does not fail a socket whose queue is full", () =>
  Effect.gen(function* () {
    const { readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, "0000_0100");
    yield* Fiber.join(fiber);

    const offsets = Array.makeBy(20, (index) =>
      Offset.make(`0000_${String(101 + index).padStart(4, "0")}`),
    );

    for (const offset of offsets) batch(socket, offset, [1]);
    // Past the 25 s frame deadline, and short of the 30 s idle close.
    yield* TestClock.adjust("29 seconds");

    let from: StartOffset = Offset.make("0000_0100");

    for (const offset of offsets) {
      const next = yield* readNext({ offset: from });
      expect(next.nextOffset).toBe(offset);
      from = offset;
    }
  }).pipe(Effect.scoped),
);

const failedOpens = [
  [200, undefined],
  [404, "StreamNotFound"],
  [410, "StreamGone"],
  [400, "InvalidReadRequest"],
] as const;

for (const [status, tag] of failedOpens)
  it.effect(`12. a failed open reads once with long-poll (HTTP ${status})`, () =>
    Effect.gen(function* () {
      const { sockets, calls, readNext } = yield* harness({
        http: () => (status === 200 ? longPollPage(O1) : new Response("refused", { status })),
      });

      const fiber = yield* Effect.forkChild(Effect.exit(readNext({ offset: "-1" })));
      yield* until(() => sockets[0]?.listening("open") === true);
      sockets[0]?.refuse();

      const exit = yield* Fiber.join(fiber);

      expect(calls).toHaveLength(1);
      expect(calls[0]?.searchParams.get("live")).toBe("long-poll");
      expect(calls[0]?.searchParams.get("offset")).toBe("-1");

      if (tag === undefined) expect(exit).toMatchObject({ value: { nextOffset: O1 } });
      else
        expect(Exit.isFailure(exit) && exit.cause.reasons[0]).toMatchObject({
          error: { _tag: tag },
        });
    }).pipe(Effect.scoped),
  );

it.effect("13. after a refused upgrade, the stream uses long-poll for 5 minutes", () =>
  Effect.gen(function* () {
    let status = 200;

    const { sockets, calls, readNext } = yield* harness({
      http: () => (status === 200 ? longPollPage(O1) : new Response("busy", { status })),
    });

    const fiber = yield* Effect.forkChild(readNext({ offset: "-1" }));
    yield* until(() => sockets[0]?.listening("open") === true);
    sockets[0]?.refuse();
    yield* Fiber.join(fiber);

    yield* readNext({ offset: O1 });
    expect(sockets).toHaveLength(1);
    expect(calls).toHaveLength(2);

    yield* TestClock.adjust("5 minutes");
    status = 503;
    const retry = yield* Effect.forkChild(Effect.flip(readNext({ offset: O1 })));
    yield* until(() => sockets[1]?.listening("open") === true);
    sockets[1]?.refuse();
    expect(yield* Fiber.join(retry)).toMatchObject({ _tag: "TransportFault", status: 503 });

    // A long-poll that failed with a retryable fault sets nothing: the next call tries the socket.
    const again = yield* Effect.forkChild(Effect.flip(readNext({ offset: O1 })));
    yield* until(() => sockets[2]?.listening("open") === true);
    sockets[2]?.refuse();
    yield* Fiber.join(again);
    expect(sockets).toHaveLength(3);
  }).pipe(Effect.scoped),
);

it.effect("14. close 4100 continues over HTTP until a page is up to date", () =>
  Effect.gen(function* () {
    let upToDate = false;

    const { sockets, calls, readNext, connect } = yield* harness({
      http: (url) => {
        const start = url.searchParams.get("offset") === "-1";

        const headers = new Headers({
          "content-type": "application/json",
          "stream-next-offset": start ? O1 : O2,
        });

        if (upToDate) headers.set("stream-up-to-date", "true");

        return new Response(start ? "[1]" : "[2]", { status: 200, headers });
      },
    });

    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    socket.text(control({ streamNextOffset: "-1", streamCursor: "c0" }));
    socket.serverClose(4100);

    const first = yield* Fiber.join(fiber);

    expect(first).toMatchObject({ nextOffset: O1, upToDate: false, timedOut: false });
    expect(calls[0]?.searchParams.get("live")).toBeNull();

    upToDate = true;
    expect(yield* readNext({ offset: O1 })).toMatchObject({ nextOffset: O2, upToDate: true });
    expect(sockets).toHaveLength(1);

    const reopened = yield* Effect.forkChild(readNext({ offset: O2 }));
    yield* until(() => sockets.length === 2);
    expect(calls).toHaveLength(2);
    yield* Fiber.interrupt(reopened);
  }).pipe(Effect.scoped),
);

it.effect("15. a closed control is a closed batch, and the next read opens a new socket", () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    socket.text(control({ streamNextOffset: O3, streamClosed: true }));

    expect(yield* Fiber.join(fiber)).toMatchObject({
      nextOffset: O3,
      closed: true,
      upToDate: true,
    });
    expect(socket.closedWith).toBe(1000);

    const next = yield* Effect.forkChild(readNext({ offset: O3 }));
    yield* until(() => sockets.length === 2);
    yield* Fiber.interrupt(next);
  }).pipe(Effect.scoped),
);

it.effect(
  "16. headers go to the constructor, and a constructor that rejects them is a configuration fault",
  () =>
    Effect.gen(function* () {
      const withHeaders = yield* harness({ headers: { authorization: "Bearer t" } });
      const opened = yield* withHeaders.connect({ offset: "-1" }, 0);
      batch(opened.socket, O1);
      yield* Fiber.join(opened.fiber);
      expect(opened.socket.options).toEqual({
        protocols: "streamsy-live.v1",
        headers: { authorization: "Bearer t" },
      });

      const rejecting = yield* harness({
        headers: { authorization: "Bearer t" },
        construct: () => {
          throw new TypeError("WebSocket client options are not supported");
        },
      });

      const error = yield* Effect.flip(rejecting.readNext({ offset: "-1" }));

      expect(error).toMatchObject({
        _tag: "TransportFault",
        reason: "configuration",
        isRetryable: false,
      });
      expect(rejecting.calls).toEqual([]);
    }).pipe(Effect.scoped),
);

it.effect("17. the socket closes 30 s after the last caller leaves", () =>
  Effect.gen(function* () {
    const { connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, O1);
    yield* Fiber.join(fiber);

    yield* TestClock.adjust("29 seconds");
    expect(socket.closedWith).toBeUndefined();
    yield* TestClock.adjust("1 second");
    expect(socket.closedWith).toBe(1000);
  }).pipe(Effect.scoped),
);

it.effect("18. connections that end in a fault reopen with growing delays", () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect, accept } = yield* harness();
    const first = yield* connect({ offset: "-1" }, 0);
    batch(first.socket, O1);
    yield* Fiber.join(first.fiber);
    first.socket.serverClose(1011);
    yield* Effect.flip(readNext({ offset: O1 }));

    // One fault: about 200 ms, jittered by up to 20%.
    const second = yield* Effect.forkChild(readNext({ offset: O1 }));
    yield* TestClock.adjust("150 millis");
    expect(sockets).toHaveLength(1);
    yield* TestClock.adjust("100 millis");
    const reopened = yield* accept(1);
    batch(reopened, O1);
    yield* Fiber.join(second);
    reopened.serverClose(1011);
    yield* Effect.flip(readNext({ offset: O1 }));

    // Two faults: about 400 ms.
    const third = yield* Effect.forkChild(readNext({ offset: O1 }));
    yield* TestClock.adjust("310 millis");
    expect(sockets).toHaveLength(2);
    yield* TestClock.adjust("180 millis");
    yield* until(() => sockets[2]?.listening("open") === true);
    yield* Fiber.interrupt(third);
  }).pipe(Effect.scoped),
);

it.effect("19. a defect in the frame pump fails the waiting read, and the next read reopens", () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    socket.autoPong = true;
    batch(socket, O1);
    yield* Fiber.join(fiber);

    const waiting = yield* Effect.forkChild(Effect.exit(readNext({ offset: O1 })));
    yield* Effect.yieldNow;
    // The decoder reads `byteLength` of the null payload when the control arrives.
    socket.malformed();
    socket.text(control({ streamNextOffset: O2, upToDate: true }));
    yield* TestClock.adjust("30 seconds");

    const exit = yield* Fiber.join(waiting);

    expect(Exit.isFailure(exit)).toBe(true);
    expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toMatchObject({
      _tag: "TransportFault",
      reason: "request",
      isRetryable: true,
    });
    expect(socket.closedWith).toBe(1000);

    // The fault counts as a failure, so the reopen waits about 200 ms.
    const next = yield* Effect.forkChild(readNext({ offset: O1 }));
    yield* TestClock.adjust("250 millis");
    yield* until(() => sockets.length === 2);
    yield* Fiber.interrupt(next);
  }).pipe(Effect.scoped),
);

it.effect('20. reads from "-1" on an empty stream wait on one socket', () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    socket.autoPong = true;
    batch(socket, EMPTY);
    const empty = yield* Fiber.join(fiber);
    expect(empty).toMatchObject({ messages: [], nextOffset: EMPTY, upToDate: true });

    // An empty page gives the caller nothing to save, so it can ask for "-1" again.
    const parked = yield* Effect.forkChild(readNext({ offset: "-1", cursor: empty.cursor }));
    yield* TestClock.adjust("30 seconds");
    expect(yield* Fiber.join(parked)).toMatchObject({ messages: [], nextOffset: EMPTY });
    expect(sockets).toHaveLength(1);

    const waiting = yield* Effect.forkChild(readNext({ offset: "-1" }));
    yield* Effect.yieldNow;
    batch(socket, O1, [1]);
    const first = yield* Fiber.join(waiting);
    expect(first).toMatchObject({ nextOffset: O1, timedOut: false });
    expect(first.messages).toHaveLength(1);
    expect(sockets).toHaveLength(1);
  }).pipe(Effect.scoped),
);

it.effect('21. after a message, a read from "-1" opens a new socket', () =>
  Effect.gen(function* () {
    const { sockets, readNext, connect } = yield* harness();
    const { fiber, socket } = yield* connect({ offset: "-1" }, 0);
    batch(socket, EMPTY);
    batch(socket, O1, [1]);
    // An empty page after the message must not make "-1" the socket's position again.
    batch(socket, O1);
    yield* Fiber.join(fiber);
    yield* readNext({ offset: EMPTY });
    yield* readNext({ offset: O1 });

    const replay = yield* connect({ offset: "-1" }, 1);
    batch(replay.socket, O1, [1]);
    expect((yield* Fiber.join(replay.fiber)).messages).toHaveLength(1);
    expect(sockets).toHaveLength(2);
    expect(sockets[1]?.url).toContain("offset=-1");
  }).pipe(Effect.scoped),
);
