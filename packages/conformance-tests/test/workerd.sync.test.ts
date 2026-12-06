/* oxlint-disable effecttsgo/async-function, effecttsgo/global-date, effecttsgo/strict-effect-provide -- Each vitest case is an entry point that runs one Effect program against real workerd sockets. */
/**
 * Sync on Cloudflare: a `@streamsy/sync` engine follows a State stream that a
 * Durable Object hosts, over `RemoteStreams` with `live: "websocket"`, and
 * confirms a mutation by the `Frontier.token` that the object's write endpoint
 * answers.
 *
 * `@streamsy/sync` and `@streamsy/views` are not dependencies of this package,
 * so the test loads their built `dist` by path. Run `bun run build` first.
 */
import { dirname, resolve as resolvePath } from "node:path";
import { fileURLToPath } from "node:url";
import { Array, Effect, Layer, Option, Order, Predicate, Schema, Stream } from "effect";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { Socket } from "effect/socket";
import { Miniflare } from "miniflare";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Frontier } from "@streamsy/core";
import { RemoteStreams } from "@streamsy/http";
// oxlint-disable-next-line import/no-relative-packages -- Not a dependency of this package; see the header.
import { Sync } from "../../sync/dist/index.js";
// oxlint-disable-next-line import/no-relative-packages -- Not a dependency of this package; see the header.
import { View } from "../../views/dist/index.js";
import { SyncItems, syncStreams } from "../src/sync-streams.ts";

const workerPath = resolvePath(
  dirname(fileURLToPath(import.meta.url)),
  "../dist/live-worker/worker.js",
);

let miniflare: Miniflare;

let origin = "";

let counter = 0;

/** A fresh workspace per test, so each test uses its own object. */
const unique = (name: string) => `${name}-${Date.now()}-${(counter += 1)}`;

const all = Sync.query({
  name: "all",
  args: SyncItems.paramCodecs,
  view: View.from(SyncItems, "item"),
});

interface Write {
  readonly id: string;
  readonly total: number;
  readonly txid?: string;
  readonly close?: boolean;
}

/** The write endpoint: one upsert, answered with its `Frontier.token`. */
const write = (workspace: string, body: Write) =>
  Effect.gen(function* () {
    const http = yield* HttpClient.HttpClient;

    const request = HttpClientRequest.post(`${origin}/sync/write/${workspace}`).pipe(
      HttpClientRequest.bodyJsonUnsafe(body),
    );

    const response = yield* http.execute(request);

    return yield* HttpClientResponse.schemaBodyJson(Frontier.Token)(response);
  });

const save = Sync.mutation({
  name: "save",
  args: SyncItems.paramCodecs,
  error: Schema.Never,
  optimistic: (tx, { workspace }) =>
    tx.at(SyncItems, { workspace }).item.upsert({ id: "n2", total: 2 }),
  send: ({ workspace }, { txid }) => write(workspace, { id: "n2", total: 2, txid }),
});

/** What the client sent: socket URLs and the `live` mode of each HTTP read. */
interface Traffic {
  readonly sockets: Array<string>;
  readonly live: Array<string>;
}

/** The engine over the object's streams, with the global constructor and a traffic log. */
const engine = (traffic: Traffic) => {
  const http = Layer.effect(
    HttpClient.HttpClient,
    Effect.map(
      HttpClient.HttpClient,
      HttpClient.tapRequest((request) =>
        Effect.sync(() => {
          for (const [key, value] of request.urlParams.params)
            if (key === "live") traffic.live.push(Predicate.isString(value) ? value : "");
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

  const remote = RemoteStreams.layer(syncStreams, {
    baseUrl: `${origin}/sync`,
    live: "websocket",
  }).pipe(Layer.provide([http, sockets]));

  return Sync.layer({ streams: syncStreams }).pipe(
    Layer.provideMerge(remote),
    Layer.provideMerge(FetchHttpClient.layer),
  );
};

const ids = (result: Sync.Result<ReadonlyArray<{ readonly id: string }>>) =>
  Array.sort(
    Array.map(result.rows, (row) => row.id),
    Order.String,
  );

describe("Sync on a Durable Object over live sockets", () => {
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
      durableObjects: { SYNC: { className: "SyncObject", useSQLite: true } },
    });

    origin = (await miniflare.ready).origin;
  });

  afterAll(() => miniflare?.dispose());

  test("a mutation confirms by the write endpoint's Frontier.token, and a close reaches the engine", async () => {
    const workspace = unique("s1");
    const traffic: Traffic = { sockets: [], live: [] };

    const result = await Effect.runPromise(
      Effect.gen(function* () {
        const params = { workspace };
        yield* (yield* SyncItems).at(params).create();
        yield* write(workspace, { id: "n1", total: 1 });

        const sync = yield* Sync.Engine;
        const entry = yield* sync.entry(all, params);

        const until = (when: (ids: ReadonlyArray<string>) => boolean) =>
          entry.results.pipe(
            Stream.filter((current) => when(ids(current))),
            Stream.runHead,
            Effect.map(Option.getOrThrow),
            Effect.timeout("10 seconds"),
          );

        yield* until((rows) => rows.includes("n1"));

        // `mutate` returns once the replica reached the token, over the socket.
        yield* sync.mutate(save, params).pipe(Effect.timeout("10 seconds"));
        const confirmed = yield* until((rows) => rows.includes("n2"));
        const online = yield* sync.status;

        // The server closes the stream with one more row.
        yield* write(workspace, { id: "n3", total: 3, close: true });
        const final = yield* until((rows) => rows.includes("n3"));

        const closed = yield* sync.statusChanges.pipe(
          Stream.filter((status) => Array.every(status.streams, (stream) => stream.closed)),
          Stream.runHead,
          Effect.map(Option.getOrThrow),
          Effect.timeout("10 seconds"),
        );

        return { confirmed, online, final, closed };
      }).pipe(Effect.scoped, Effect.provide(engine(traffic))),
    );

    expect(ids(result.confirmed)).toEqual(["n1", "n2"]);
    expect(result.confirmed.pending).toBe(false);
    expect(result.online).toMatchObject({ online: true, pending: [] });
    expect(ids(result.final)).toEqual(["n1", "n2", "n3"]);
    expect(result.closed.streams).toMatchObject([{ closed: true, caughtUp: true }]);

    // The live reads went over the socket, never over long-poll.
    expect(traffic.sockets.length).toBeGreaterThan(0);
    expect(traffic.sockets[0]).toMatch(/^ws:.*\/sync\/items\/s1-.*live=websocket/);
    expect(traffic.live).toEqual([]);
  });
});
