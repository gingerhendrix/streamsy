/* oxlint-disable effecttsgo/async-function -- This test entry owns the real workerd boundary. */
import type {
  DurableObjectNamespace,
  DurableObjectState,
  ExportedHandler,
  WebSocket,
} from "@cloudflare/workers-types";
import { Effect, Layer, Option, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { Http } from "@streamsy/http";
import { DurableState, Frontier, StorageOwner, StreamId, Streamsy } from "@streamsy/core";
import { ownerParts } from "@streamsy/core/internal";
import {
  Placement,
  StreamsyObject,
  Wakeup,
  router,
  type LiveConfiguration,
} from "@streamsy/cloudflare";
import { ProjectionWakeup } from "@streamsy/projection";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import {
  SyncItems,
  SyncWrite,
  SyncWrites,
  projectedStreams,
  syncProjection,
  syncStreams,
} from "./sync-streams.ts";

/**
 * The workerd entry for `test/workerd.websocket.test.ts`,
 * `test/workerd.remote-websocket.test.ts` and `test/workerd.sync.test.ts`. It is
 * not the conformance worker and is never deployed. `/__test/*` routes report and
 * change object state for the tests.
 */
interface Env {
  readonly LIVE: DurableObjectNamespace;
  readonly SMALL: DurableObjectNamespace;
  readonly PLAIN: DurableObjectNamespace;
  /** Bound only by `test/workerd.sync.test.ts`. */
  readonly SYNC: DurableObjectNamespace;
  /** Bound only by `test/workerd.sync.test.ts`. */
  readonly PROJECTED: DurableObjectNamespace;
}

const streams = Streamsy.group(Streamsy.Wildcard);

const encoder = new TextEncoder();

/** Per isolate. Workerd builds a new object instance after hibernation. */
const counters = { constructions: 0, messages: 0, reads: 0 };

/** Counts every `GET` that reaches the app, including the host's internal pushes. */
const countReads = HttpRouter.middleware(
  (handler) =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;

      if (request.method === "GET") counters.reads += 1;

      return yield* handler;
    }),
  { global: true },
);

/** While `alarm/trigger` exists, the alarm appends to `alarm/target` and removes the trigger. */
const alarmAppend = Wakeup.make<StorageOwner | Streamsy.Wildcard>({
  name: "test/alarm-append",
  next: StorageOwner.use((owner) =>
    ownerParts(owner).storage.record(StreamId.make("alarm/trigger")),
  ).pipe(Effect.map(Option.map(() => 0))),
  run: Effect.gen(function* () {
    const wildcard = yield* Streamsy.Wildcard;
    yield* wildcard.wire.append(StreamId.make("alarm/target"), {
      data: encoder.encode("from-alarm"),
      contentType: "text/plain",
    });
    yield* wildcard.wire.remove(StreamId.make("alarm/trigger"));
  }),
});

/**
 * Appends one message to the stream and trims through it, in one request. The host pushes
 * after the request, so an open socket then is behind the trim point.
 */
const appendAndTrim = HttpRouter.add(
  "POST",
  "/:group/:name/append-and-trim",
  Effect.gen(function* () {
    const { group = "", name = "" } = yield* HttpRouter.params;
    const id = StreamId.make(`${group}/${name}`);
    const { wire } = yield* Streamsy.Wildcard;

    const { offset } = yield* wire.append(id, {
      data: encoder.encode("[0]"),
      contentType: "application/json",
    });

    return HttpServerResponse.jsonUnsafe(yield* wire.trim(id, { through: offset }));
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(HttpServerResponse.jsonUnsafe({ error: String(error) }, { status: 400 })),
    ),
  ),
);

const objectClass = (prefix: `/${string}`, live: LiveConfiguration | undefined) =>
  class extends StreamsyObject.make<Env, Streamsy.Services<typeof streams>>({
    app: Layer.mergeAll(
      Http.routes(streams, { prefix, access: "full" }),
      appendAndTrim,
      countReads,
    ),
    layer: (state) =>
      DurableObjectStorage.layer(streams, {
        client: { storage: state.storage },
        longPollTimeoutMs: 1_500,
      }),
    wakeups: [alarmAppend],
    live,
  }) {
    // The instance id tells a test that workerd built a new instance after hibernation.
    // oxlint-disable-next-line effecttsgo/crypto-random-uuid -- A plain class field outside Effect.
    readonly #instance = crypto.randomUUID();
    readonly #state: DurableObjectState;

    constructor(state: DurableObjectState, env: Env) {
      super(state, env);
      this.#state = state;
      counters.constructions += 1;
    }

    override fetch(request: Request): Promise<Response> {
      const url = new URL(request.url);

      if (url.pathname === "/__test/state")
        return Promise.resolve(Response.json({ instance: this.#instance, ...counters }));

      if (url.pathname === "/__test/reset-reads") {
        counters.reads = 0;

        return Promise.resolve(Response.json({ ok: true }));
      }

      if (url.pathname === "/__test/attachments") {
        const version = Number(url.searchParams.get("v"));

        for (const ws of this.#state.getWebSockets("streamsy:live"))
          ws.serializeAttachment({ v: version });

        return Promise.resolve(Response.json({ ok: true }));
      }

      return super.fetch(request);
    }

    override webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
      counters.messages += 1;

      return super.webSocketMessage(ws, message);
    }
  };

/** Default options, mounted at `/`. */
export class LiveObject extends objectClass("/", { websocket: true }) {}

/** Small caps, mounted at `/small`. */
export class SmallObject extends objectClass("/small", {
  websocket: { prefix: "/small", maxSockets: 2, maxCatchUpBytes: 64, maxPushBytes: 64 },
}) {}

/** The transport left off, mounted at `/plain`. */
export class PlainObject extends objectClass("/plain", undefined) {}

/**
 * A sync server's write endpoint: it appends the change with the mutation's
 * txid to the workspace's State stream, and answers the `Frontier.token` of the
 * append. A client's engine confirms the write when its replica reaches it.
 */
const syncWrite = HttpRouter.add(
  "POST",
  "/sync/write/:workspace",
  Effect.gen(function* () {
    const workspace = (yield* HttpRouter.params).workspace ?? "";
    const request = yield* HttpServerRequest.HttpServerRequest;
    const input = yield* request.json.pipe(Effect.flatMap(Schema.decodeUnknownEffect(SyncWrite)));
    const address = SyncItems.address({ workspace });
    const headers = input.txid === undefined ? {} : { headers: { txid: input.txid } };
    const change = DurableState.upsert("item", { id: input.id, total: input.total }, headers);
    const items = (yield* SyncItems).at({ workspace });

    const appended = yield* items.append(
      DurableState.changes(address, [change]),
      input.close === true ? { close: true } : undefined,
    );

    return HttpServerResponse.jsonUnsafe(Frontier.token(address, appended));
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(HttpServerResponse.jsonUnsafe({ error: String(error) }, { status: 400 })),
    ),
  ),
);

/** One object per workspace hosts its State stream, the write endpoint and live sockets, under `/sync`. */
export class SyncObject extends StreamsyObject.make<Env, Streamsy.Services<typeof syncStreams>>({
  app: Layer.merge(Http.routes(syncStreams, { prefix: "/sync", access: "full" }), syncWrite),
  layer: (state) =>
    DurableObjectStorage.layer(syncStreams, {
      client: { storage: state.storage },
      longPollTimeoutMs: 1_500,
    }),
  live: { websocket: { prefix: "/sync" } },
}) {}

/**
 * A projected sync server's write endpoint: it appends the write with the
 * mutation's txid to the workspace's source stream, and answers the
 * `Frontier.token` of that append. The token names the source stream, which
 * the client does not read. The projection runs later, from the object's alarm,
 * and its frontier row on the projected stream confirms the write.
 */
const projectedWrite = HttpRouter.add(
  "POST",
  "/projected/write/:workspace",
  Effect.gen(function* () {
    const workspace = (yield* HttpRouter.params).workspace ?? "";
    const request = yield* HttpServerRequest.HttpServerRequest;
    const input = yield* request.json.pipe(Effect.flatMap(Schema.decodeUnknownEffect(SyncWrite)));
    const address = SyncWrites.address({ workspace });
    const appended = yield* (yield* SyncWrites).at({ workspace }).append([input]);

    return HttpServerResponse.jsonUnsafe(Frontier.token(address, appended));
  }).pipe(
    Effect.catch((error) =>
      Effect.succeed(HttpServerResponse.jsonUnsafe({ error: String(error) }, { status: 400 })),
    ),
  ),
);

const projectedLayer = (state: DurableObjectState) =>
  DurableObjectStorage.layer(projectedStreams, {
    client: { storage: state.storage },
    longPollTimeoutMs: 1_500,
  });

/**
 * One object per workspace hosts its source and projected streams, the write
 * endpoint and live sockets, under `/projected`. A `ProjectionWakeup` runs the
 * projection after each commit to the source stream.
 */
export class ProjectedSyncObject extends StreamsyObject.make<
  Env,
  Layer.Success<ReturnType<typeof projectedLayer>>
>({
  app: Layer.merge(
    Http.routes(projectedStreams, { prefix: "/projected", access: "full" }),
    projectedWrite,
  ),
  layer: projectedLayer,
  live: { websocket: { prefix: "/projected" } },
  wakeups: [ProjectionWakeup.attach(syncProjection)],
}) {}

/** Streams that share a first path segment share an object, so a wakeup can reach both. */
const byGroup = Placement.byKey((path) => path.split("/")[0] ?? path);

const live = router<Env>({ placement: byGroup, namespace: (env) => env.LIVE });

const small = router<Env>({
  prefix: "/small",
  placement: byGroup,
  namespace: (env) => env.SMALL,
});

/** `items/<workspace>` and `write/<workspace>` reach the same object. */
const sync = router<Env>({
  prefix: "/sync",
  placement: Placement.byKey((path) => path.split("/").at(-1) ?? path),
  namespace: (env) => env.SYNC,
});

/** `writes/<workspace>`, `projected/<workspace>` and `write/<workspace>` reach the same object. */
const projected = router<Env>({
  prefix: "/projected",
  placement: Placement.byKey((path) => path.split("/").at(-1) ?? path),
  namespace: (env) => env.PROJECTED,
});

const plain = router<Env>({
  prefix: "/plain",
  placement: byGroup,
  namespace: (env) => env.PLAIN,
});

export default {
  fetch(request, env, context) {
    const url = new URL(request.url);

    // `/__test/<route>?stream=<path>` reaches the object that holds `<path>`.
    if (url.pathname.startsWith("/__test/")) {
      const stream = url.searchParams.get("stream") ?? "";
      const namespace = stream.startsWith("small/") ? env.SMALL : env.LIVE;
      const group = stream.replace(/^small\//, "").split("/")[0] ?? "";

      return namespace.get(namespace.idFromName(group)).fetch(request.url, { method: "POST" });
    }

    const target = url.pathname.startsWith("/sync/")
      ? sync
      : url.pathname.startsWith("/projected/")
        ? projected
        : url.pathname.startsWith("/small/")
          ? small
          : url.pathname.startsWith("/plain/")
            ? plain
            : live;

    return target.fetch?.(request, env, context) ?? new Response(null, { status: 500 });
  },
} satisfies ExportedHandler<Env>;
