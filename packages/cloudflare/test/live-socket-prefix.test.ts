import type { DurableObjectState } from "@cloudflare/workers-types";
import { expect, it } from "@effect/vitest";
import { afterEach, beforeEach, vi } from "vitest";
import { Array, Cause, Effect, Layer, Logger, Schema } from "effect";
import { HttpRouter } from "effect/http";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { Http } from "@streamsy/http";
import { type LiveConfiguration, liveSettings, makeLiveSockets } from "../src/live-socket.ts";

class Notes extends Streamsy.json<Notes>()("LiveSocketPrefix/Notes", "notes", {
  schema: Schema.String,
}) {}

const notes = Streamsy.group(Notes);

/** The per-socket state the object keeps: version, ids, offsets and the content type. */
type SocketAttachment = Readonly<Record<string, string | number>>;

/** The server end of a socket: what the object sends and the state it keeps. */
class FakeSocket {
  readonly sent: Array<string | Uint8Array> = [];
  readonly closed: Array<number> = [];
  tags: ReadonlyArray<string> = [];
  attachment: SocketAttachment | undefined;
  send(frame: string | Uint8Array) {
    this.sent.push(frame);
  }
  close(code: number) {
    this.closed.push(code);
  }
  serializeAttachment(value: SocketAttachment) {
    this.attachment = structuredClone(value);
  }
  deserializeAttachment() {
    return this.attachment;
  }
}

/** The platform's socket pair. Bun has no `WebSocketPair`. */
class FakePair {
  readonly 0 = new FakeSocket();
  readonly 1 = new FakeSocket();
}

beforeEach(() => {
  vi.stubGlobal("WebSocketPair", FakePair);
});

afterEach(() => {
  vi.unstubAllGlobals();
});

/** The hibernation API of the platform state, over an in-memory socket list. */
const fakeState = (sockets: Array<FakeSocket>): DurableObjectState => {
  const state = {
    acceptWebSocket: (ws: FakeSocket, tags: ReadonlyArray<string>) => {
      ws.tags = tags;
      sockets.push(ws);
    },
    getWebSockets: (tag: string) => Array.filter(sockets, (ws) => ws.tags.includes(tag)),
  };

  // SAFETY: live sockets call only these two methods of the state, and only these
  // methods of each socket, which FakeSocket implements.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion, anti-slop/no-chained-type-assertions -- SAFETY: see above.
  return state as unknown as DurableObjectState;
};

const request = (path: string, init?: RequestInit) => new Request(`https://object${path}`, init);

const upgrade = (path: string) =>
  request(`${path}?offset=-1&live=websocket`, {
    headers: { upgrade: "websocket", "sec-websocket-protocol": "streamsy-live.v1" },
  });

interface Entry {
  readonly level: string;
  readonly text: string;
}

/**
 * Routes at `/streams` and live sockets with `live`: create `notes`, connect to
 * `/streams/notes`, then append once.
 */
const connectAndAppend = (live: LiveConfiguration) =>
  Effect.gen(function* () {
    const sockets: Array<FakeSocket> = [];
    const entries: Array<Entry> = [];

    const logger = Logger.make(({ logLevel, message, cause }) => {
      entries.push({
        level: logLevel,
        text: `${Array.join(Array.map([message].flat(), String), " ")} ${Cause.pretty(cause)}`,
      });
    });

    const context = yield* Layer.build(MemoryStorage.layer(notes));

    const web = HttpRouter.toWebHandler(
      Http.routes(notes, { prefix: "/streams", access: "full" }).pipe(
        HttpRouter.provideRequest(Layer.succeedContext(context)),
      ),
      { disableLogger: true },
    );

    yield* Effect.addFinalizer(() => Effect.promise(() => web.dispose()));

    const handle = (input: Request) => Effect.promise(() => web.handler(input));

    const liveSockets = yield* makeLiveSockets(
      fakeState(sockets),
      web.handler,
      liveSettings(live),
    ).pipe(Effect.provide(context));

    const created = yield* handle(
      request("/streams/notes", { method: "PUT", headers: { "content-type": "application/json" } }),
    );

    expect(created.status).toBe(201);

    yield* liveSockets.settle;

    const connect = upgrade("/streams/notes");
    expect(liveSockets.accepts(connect)).toBe(true);

    const response = yield* liveSockets
      .connect(connect)
      .pipe(Effect.provideService(Logger.CurrentLoggers, new Set([logger])));

    const before = Array.map(sockets, (ws) => ws.sent.length);

    const appended = yield* handle(
      request("/streams/notes", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: '"hello"',
      }),
    );

    expect(appended.status).toBe(204);

    yield* liveSockets.settle;

    const pushed = Array.map(sockets, (ws, index) => ws.sent.length - (before[index] ?? 0));

    return { response, sockets, pushed, entries };
  });

it.live("a live prefix that does not match the routes refuses the upgrade and logs it", () =>
  Effect.gen(function* () {
    // Routes at `/streams`, live sockets at the default `/`: the socket would be keyed
    // `streams/notes`, while commits name `notes`.
    const { response, sockets, entries } = yield* connectAndAppend({ websocket: true });

    expect(response.status).toBe(426);
    expect(sockets).toHaveLength(0);

    const errors = Array.filter(entries, (entry) => entry.level === "Error");
    expect(errors).toHaveLength(1);
    expect(errors[0]?.text).toContain("live.websocket.prefix");
    expect(errors[0]?.text).toContain("streams/notes");
  }).pipe(Effect.scoped),
);

it.live("a live prefix that matches the routes accepts the upgrade and pushes commits", () =>
  Effect.gen(function* () {
    const { response, sockets, pushed, entries } = yield* connectAndAppend({
      websocket: { prefix: "/streams" },
    });

    expect(response.status).toBe(101);
    expect(sockets).toHaveLength(1);
    expect(sockets[0]?.tags).toContain("s:notes");
    // The message and its control frame.
    expect(pushed).toEqual([2]);
    expect(entries).toEqual([]);
  }).pipe(Effect.scoped),
);
