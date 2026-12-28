/* oxlint-disable effecttsgo/strict-effect-provide, effecttsgo/async-function, effecttsgo/global-timers, effecttsgo/new-promise, effecttsgo/run-effect-inside-effect -- Each test owns a complete host. The scripted socket plays the server outside Effect, and the host runs in its own runtime so that its long-polls use the real clock. */
/**
 * The engine over `RemoteStreams` with `live: "websocket"`: a `readNext` that waits
 * on a socket with no timeout of its own (design 13).
 *
 * The client is the real websocket client. Its sockets are `LiveSocket`s, which play a
 * `streamsy-live.v1` server by reading the in-process HTTP handler with long-poll, as a
 * Durable Object reads its own storage. The test can drop every socket and refuse new
 * ones, and fails every HTTP request of the client meanwhile, as a lost network does.
 */
import { DurableState, MemoryStorage, Streamsy } from "@streamsy/core";
import { Http, RemoteStreams } from "@streamsy/http";
import { View } from "@streamsy/views";
import {
  Array,
  Context,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Order,
  Predicate,
  Schedule,
  Schema,
  Scope,
  Stream,
} from "effect";
import { HttpClient, HttpClientError, HttpClientResponse, HttpRouter } from "effect/http";
import { Socket } from "effect/socket";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { MutationUnconfirmed, Sync } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncSocket/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const id = Items.address(params).id;

const all = Sync.query({
  name: "all",
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
});

const origin = "http://host.test/streams";

const encoder = new TextEncoder();

type EventType = "open" | "message" | "error" | "close";

type Listener = (event: Socket.WebSocketEvent) => void;

/** The in-process server: its storage and its HTTP handler. */
interface Host {
  readonly context: Context.Context<Items>;
  readonly handler: (request: Request) => Promise<Response>;
}

/** What the test controls and records about the link between client and server. */
interface Link {
  down: boolean;
  readonly sockets: Array<LiveSocket>;
}

/** One event loop turn, so real promises of the host can settle. */
const turn = Effect.promise(() => new Promise<void>((resolve) => setImmediate(resolve)));

const header = (response: Response, name: string) => response.headers.get(name) ?? undefined;

/** A `control` frame of `streamsy-live.v1`. */
interface ControlFrame {
  readonly type: "control";
  readonly streamNextOffset: string;
  streamCursor?: string;
  streamClosed?: boolean;
  upToDate?: boolean;
}

/** A `WebSocketLike` whose server side reads the host over long-poll. */
class LiveSocket implements Socket.WebSocketLike {
  readyState = 0;
  readonly url: URL;
  readonly #listeners = new Map<EventType, Map<Listener, boolean>>();
  readonly #abort = new AbortController();

  constructor(
    url: string,
    readonly host: Host,
    link: Link,
  ) {
    this.url = new URL(url);
    link.sockets.push(this);
    // The client adds its listeners after the constructor returns.
    setTimeout(() => {
      if (link.down) {
        this.#refuse();

        return;
      }

      void this.#serve().catch(() => this.drop());
    }, 0);
  }

  get offset() {
    return this.url.searchParams.get("offset");
  }

  addEventListener(type: EventType, listener: Listener, options?: { readonly once?: boolean }) {
    const listeners = this.#listeners.get(type) ?? new Map<Listener, boolean>();
    listeners.set(listener, options?.once === true);
    this.#listeners.set(type, listeners);
  }

  removeEventListener(type: EventType, listener: Listener) {
    this.#listeners.get(type)?.delete(listener);
  }

  close() {
    this.readyState = 3;
    this.#abort.abort();
  }

  send(data: string | Uint8Array) {
    // The Cloudflare runtime answers `ping` without waking the object.
    if (data === "ping") this.#emit("message", { data: "pong" });
  }

  /** The connection drops: no close frame, as when the network goes away. */
  drop() {
    if (this.readyState === 3) return;
    this.#serverClose(1006);
  }

  #emit(type: EventType, event: Socket.WebSocketEvent) {
    const listeners = this.#listeners.get(type);

    for (const [listener, once] of listeners ?? []) {
      if (once) listeners?.delete(listener);
      listener(event);
    }
  }

  #serverClose(code: number) {
    this.readyState = 3;
    this.#abort.abort();
    this.#emit("close", { code });
  }

  #refuse() {
    this.readyState = 3;
    this.#emit("error", {});
    this.#emit("close", { code: 1006 });
  }

  #get(path: string, query: URLSearchParams, method = "GET") {
    const url = new URL(path, origin);
    url.search = query.toString();

    return this.host.handler(new Request(url, { method, signal: this.#abort.signal }));
  }

  async #serve() {
    const path = this.url.pathname;
    const head = await this.#get(path, new URLSearchParams(), "HEAD");

    if (head.status !== 200) {
      this.#serverClose(head.status === 404 ? 4404 : 4410);

      return;
    }

    this.readyState = 1;
    this.#emit("open", {});

    this.#emit("message", {
      data: JSON.stringify({
        type: "open",
        protocol: "streamsy-live.v1",
        contentType: header(head, "content-type") ?? "application/json",
        streamNextOffset: header(head, "stream-next-offset"),
      }),
    });

    let offset = this.offset ?? "-1";
    let cursor = this.url.searchParams.get("cursor") || undefined;
    let live = false;

    while (this.readyState === 1) {
      const query = new URLSearchParams({ offset });

      if (live) query.set("live", "long-poll");

      if (live && cursor !== undefined) query.set("cursor", cursor);
      const response = await this.#get(path, query);

      if (this.readyState !== 1) return;

      if (response.status === 404 || response.status === 410) {
        this.#serverClose(response.status === 404 ? 4404 : 4410);

        return;
      }

      const next = header(response, "stream-next-offset") ?? offset;
      cursor = header(response, "stream-cursor") ?? cursor;

      // A long-poll that timed out: the socket keeps waiting.
      if (response.status === 204) {
        offset = next;
        continue;
      }

      if (response.status !== 200) {
        this.#serverClose(1011);

        return;
      }

      const body = await response.text();
      const closed = header(response, "stream-closed") === "true";
      const upToDate = header(response, "stream-up-to-date") === "true";

      const items: unknown = JSON.parse(body.length === 0 ? "[]" : body);

      if (Predicate.isIterable(items) && [...items].length > 0)
        this.#emit("message", { data: encoder.encode(body).buffer });

      // The rules of `controlFrame`: no cursor on a closed stream, `upToDate` only while open.
      const control: ControlFrame = { type: "control", streamNextOffset: next };

      if (closed) control.streamClosed = true;
      else control.streamCursor = cursor ?? "";

      if (!closed && upToDate) control.upToDate = true;
      this.#emit("message", { data: JSON.stringify(control) });

      if (closed) {
        this.#serverClose(1000);

        return;
      }

      offset = next;
      live = upToDate;
    }
  }
}

/** Builds the host in its own runtime, so its long-polls use the real clock. */
const makeHost = Effect.acquireRelease(
  Effect.promise(() =>
    Effect.runPromise(
      Effect.gen(function* () {
        const scope = yield* Scope.make();
        const context = yield* Layer.buildWithScope(MemoryStorage.layer(streams), scope);

        const edge = HttpRouter.toWebHandler(
          Http.routes(streams, { prefix: "/streams", access: "full" }).pipe(
            Layer.provideMerge(Layer.succeedContext(context)),
          ),
          { disableLogger: true },
        );

        return {
          host: { context, handler: (request: Request) => edge.handler(request) },
          dispose: () =>
            edge.dispose().then(() => Effect.runPromise(Scope.close(scope, Exit.void))),
        };
      }),
    ),
  ),
  ({ dispose }) => Effect.promise(dispose),
).pipe(Effect.map(({ host }) => host));

/** What the engine's wire returned: the items of each page and batch, and each batch. */
interface Seen {
  readonly ids: Array<string>;
  readonly batches: Array<{ readonly closed: boolean; readonly items: number }>;
}

const decoder = new TextDecoder();

const decodeChange = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ value: Schema.Struct({ id: Schema.String }) })),
);

/** The item id of each State change in a page or batch. */
const itemIds = (messages: ReadonlyArray<{ readonly data: Uint8Array }>) =>
  Array.flatMap(messages, (message) =>
    Option.match(decodeChange(decoder.decode(message.data)), {
      onNone: () => [],
      onSome: (change) => [change.value.id],
    }),
  );

/** The client: `RemoteStreams` over websockets, a gated HTTP client, and a recording wire. */
const client = (host: Host, link: Link, seen: Seen) => {
  const http = HttpClient.make((request, url, signal) =>
    link.down
      ? Effect.fail(
          new HttpClientError.HttpClientError({
            reason: new HttpClientError.TransportError({ request, description: "link down" }),
          }),
        )
      : Effect.tryPromise({
          try: () => host.handler(new Request(url, { method: request.method, signal })),
          catch: (cause) =>
            new HttpClientError.HttpClientError({
              reason: new HttpClientError.TransportError({ request, cause }),
            }),
        }).pipe(Effect.map((response) => HttpClientResponse.fromWeb(request, response))),
  );

  const remote = RemoteStreams.layer(streams, { baseUrl: origin, live: "websocket" }).pipe(
    Layer.provide(Layer.succeed(HttpClient.HttpClient, http)),
    Layer.provide(
      Layer.succeed(Socket.WebSocketConstructor, (url) => new LiveSocket(url, host, link)),
    ),
  );

  return Layer.effect(
    Items,
    Effect.map(Items, (state) => ({
      ...state,
      wire: {
        ...state.wire,
        read: (stream, options) =>
          state.wire.read(stream, options).pipe(
            Effect.tap((page) =>
              Effect.sync(() => {
                seen.ids.push(...itemIds(page.messages));
              }),
            ),
          ),
        readNext: (stream, options) =>
          state.wire.readNext(stream, options).pipe(
            Effect.tap((batch) =>
              Effect.sync(() => {
                seen.ids.push(...itemIds(batch.messages));
                seen.batches.push({ closed: batch.closed, items: batch.messages.length });
              }),
            ),
          ),
      },
    })),
  ).pipe(Layer.provide(remote));
};

/** Appends one item to the host's stream, as a write endpoint does. */
const put = (
  host: Host,
  item: string,
  options: { readonly txid?: string; readonly close?: boolean } = {},
) =>
  Effect.gen(function* () {
    const state = yield* Items;
    const headers = options.txid === undefined ? {} : { headers: { txid: options.txid } };

    return yield* state
      .at(params)
      .append(
        DurableState.changes(Items.address(params), [
          DurableState.upsert("item", { id: item, total: 1 }, headers),
        ]),
        options.close === true ? { close: true } : undefined,
      );
  }).pipe(Effect.provideContext(host.context));

/**
 * Waits for a status, moving the test clock by `step` while the client retries. The sockets and
 * the host run on real timers, so the wait is bounded by wall-clock time, not by turns.
 */
const waitStatus = (
  engine: Sync.Engine["Service"],
  checks: (status: Sync.Status) => boolean,
  step = 0,
) =>
  Effect.gen(function* () {
    const deadline = performance.now() + 5_000;

    while (performance.now() < deadline) {
      const status = yield* engine.status;

      if (checks(status)) return status;

      if (step > 0) yield* TestClock.adjust(step);
      yield* turn;
    }

    return yield* Effect.die(new Error("status not reached"));
  });

const rowIds = (result: Sync.Result<ReadonlyArray<{ readonly id: string }>>) =>
  Array.sort(
    Array.map(result.rows, (row) => row.id),
    Order.String,
  );

const current = <A>(entry: Sync.EntryHandle<A>) =>
  entry.current.pipe(Effect.map(Option.getOrThrow));

const until = <A>(entry: Sync.EntryHandle<A>, when: (result: Sync.Result<A>) => boolean) =>
  entry.results.pipe(Stream.filter(when), Stream.runHead, Effect.map(Option.getOrThrow));

/** Answers the txid that the test appends on the host. */
const save = Sync.mutation({
  name: "save",
  args: { id: Schema.String },
  error: Schema.Never,
  optimistic: (tx, args) => tx.at(Items, params).item.upsert({ id: args.id, total: 1 }),
  send: (_args, { txid }) => Effect.succeed(Sync.Txid.make({ txid })),
});

const run = <A, E>(
  program: (host: Host, link: Link, seen: Seen) => Effect.Effect<A, E, Sync.Engine | Scope.Scope>,
) =>
  Effect.gen(function* () {
    const host = yield* makeHost;
    yield* Effect.provideContext(
      Effect.flatMap(Items, (s) => s.at(params).create()),
      host.context,
    );
    const link: Link = { down: false, sockets: [] };
    const seen: Seen = { ids: [], batches: [] };

    const engine = Sync.layer({
      streams,
      confirmTimeout: "10 seconds",
      retry: { follow: Schedule.spaced(50) },
    }).pipe(Layer.provide(client(host, link, seen)));

    return yield* program(host, link, seen).pipe(Effect.provide(engine));
  }).pipe(Effect.scoped, Effect.provide(TestClock.layer()), Effect.runPromise);

test("a dropped socket sets the stream offline, pauses confirmTimeout, and a reconnect resumes with no repeated row", () =>
  run((host, link, seen) =>
    Effect.gen(function* () {
      yield* put(host, "i1");
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* until(entry, (result) => rowIds(result).includes("i1"));

      // A live append arrives over the socket.
      const second = yield* put(host, "i2");
      yield* until(entry, (result) => rowIds(result).includes("i2"));
      expect(link.sockets.length).toBeGreaterThan(0);

      const caller = yield* engine.mutate(save, { id: "x" }).pipe(Effect.forkChild);
      const sent = yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");
      const txid = sent.pending[0]?.txid ?? "";

      // The network goes away while the read waits on the socket.
      link.down = true;
      const before = link.sockets.length;

      for (const socket of link.sockets) socket.drop();

      const offline = yield* waitStatus(engine, (s) => !s.online);
      expect(offline.streams).toMatchObject([{ id, online: false, closed: false }]);

      // Past the deadline of online time, the mutation still waits.
      yield* TestClock.adjust("12 seconds");
      yield* turn;
      expect(caller.pollUnsafe()).toBeUndefined();
      expect((yield* engine.status).pending).toMatchObject([{ txid, state: "sent" }]);
      expect(link.sockets.length).toBeGreaterThan(before);

      // Meanwhile the server applies the write and one more change.
      yield* put(host, "x", { txid });
      yield* put(host, "i3");

      // Back online: the client reconnects from the offset it had reached.
      link.down = false;
      yield* waitStatus(engine, (s) => s.online, 100);
      yield* Fiber.join(caller);

      const final = yield* until(entry, (result) => rowIds(result).includes("i3"));
      expect(rowIds(final)).toEqual(["i1", "i2", "i3", "x"]);
      expect(final.pending).toBe(false);

      const resumed = Array.filter(link.sockets, (socket) => socket.readyState === 1);
      expect(Array.map(resumed, (socket) => socket.offset)).toEqual([second.offset]);
      expect(seen.ids).toEqual(["i1", "i2", "x", "i3"]);
      expect((yield* current(entry)).rows).toHaveLength(4);
    }),
  ));

test("a stream that closes over the socket closes the replica and ends a held mutation", () =>
  run((host, link, seen) =>
    Effect.gen(function* () {
      yield* put(host, "i1");
      const engine = yield* Sync.Engine;
      const entry = yield* engine.entry(all, params);
      yield* until(entry, (result) => rowIds(result).includes("i1"));

      const caller = yield* engine.mutate(save, { id: "x" }).pipe(Effect.flip, Effect.forkChild);
      yield* waitStatus(engine, (s) => s.pending[0]?.state === "sent");

      // The close carries a row but not the mutation's txid.
      yield* put(host, "i2", { close: true });

      const failure = yield* Fiber.join(caller);
      expect(failure).toBeInstanceOf(MutationUnconfirmed);
      expect(failure).toMatchObject({ mutation: "save", streams: [id] });

      const status = yield* engine.status;
      expect(status.streams).toMatchObject([{ id, closed: true, caughtUp: true }]);
      expect(status.pending).toEqual([]);

      const final = yield* current(entry);
      expect(rowIds(final)).toEqual(["i1", "i2"]);
      expect(final.pending).toBe(false);

      // The client delivered the close as one batch with `closed: true` and the row.
      expect(seen.batches.at(-1)).toEqual({ closed: true, items: 1 });
      expect(link.sockets.length).toBeGreaterThan(0);
    }),
  ));
