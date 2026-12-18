/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete host. */
import { expect, it } from "@effect/vitest";
import {
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Option,
  Schema,
  type Scope,
} from "effect";
import { HttpRouter } from "effect/http";
import {
  DurableState,
  MemoryStorage,
  Offset,
  StorageFault,
  type StreamId,
  Streamsy,
  TransportFault,
} from "@streamsy/core";
import { Protocol, StreamsReader } from "@streamsy/core/protocol";
import { Http } from "../../src/index.ts";

class Rows extends Streamsy.state<Rows>()("SnapshotTest/Rows", "rows/:id", {
  params: { id: Schema.String },
  collections: { card: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

class Private extends Streamsy.state<Private>()("SnapshotTest/Private", "private", {
  collections: { card: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

const at = Offset.make("0000000000000002_0000000000000000");

const value = { id: "a", text: 'quote " and \u0000 and 😀', nested: [1, null] };

const snapshot: Http.StateSnapshot = { offset: at, rows: [{ type: "card", key: "a", value }] };

/** A source that records the ids it is asked for. */
const recording = (answer: Effect.Effect<Option.Option<Http.StateSnapshot>>) => {
  const asked: Array<StreamId> = [];

  const source: Http.SnapshotSource = {
    snapshot: (id) => {
      asked.push(id);

      return answer;
    },
  };

  return { asked, source };
};

const serving = () => recording(Effect.succeedSome(snapshot));

/** The `touch` option of each read that reaches storage. */
const observed = (touches: Array<boolean | undefined>) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const context = yield* Layer.build(MemoryStorage.layerProtocol({ longPollTimeoutMs: 20 }));
      const reader = Context.get(context, StreamsReader);

      return Context.add(context, StreamsReader, {
        ...reader,
        read: (id, options) => {
          touches.push(options?.touch);

          return reader.read(id, options);
        },
      });
    }),
  );

interface Host {
  readonly get: (path: string, init?: RequestInit) => Effect.Effect<Response>;
  readonly touches: Array<boolean | undefined>;
}

const host = (
  options: Partial<Http.RoutesOptions<ReadonlyArray<Http.SnapshotSource>>>,
  logger = Logger.layer([]),
): Effect.Effect<Host, never, Scope.Scope> =>
  Effect.gen(function* () {
    const touches: Array<boolean | undefined> = [];
    const protocol = observed(touches);

    const storage = Protocol.bind(protocol, Streamsy.group(Rows, Private)).pipe(
      Layer.provideMerge(protocol),
    );

    const seed = Layer.effectDiscard(
      Effect.gen(function* () {
        const stream = (yield* Rows).at({ id: "one" });
        yield* stream.create();
        yield* stream.append(
          DurableState.changes(Rows, [
            DurableState.upsert("card", { id: "old" }),
            DurableState.remove("card", "old"),
          ]),
        );
        yield* (yield* Private).singleton.create();
      }).pipe(Effect.orDie),
    );

    const web = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(Streamsy.group(Rows), { prefix: "/ds", access: "read", ...options }).pipe(
            HttpRouter.provideRequest(seed.pipe(Layer.provideMerge(storage))),
            Layer.provideMerge(logger),
          ),
          { disableLogger: true },
        ),
      ),
      (edge) => Effect.promise(() => edge.dispose()),
    );

    return {
      touches,
      get: (path, init) =>
        Effect.promise(() => web.handler(new Request(`http://host/ds/${path}`, init))),
    };
  });

const json = (response: Response) => Effect.promise(() => response.json());

const text = (response: Response) => Effect.promise(() => response.text());

const start = "rows/one?offset=-1&snapshot=materialized";

/** The body of an ordinary read of the seeded stream. */
const history = [
  { type: "card", key: "old", value: { id: "old" }, headers: { operation: "upsert" } },
  { type: "card", key: "old", headers: { operation: "delete" } },
];

it.live("a read from the start answers the rows of the source, in the State wire format", () =>
  Effect.gen(function* () {
    const { source, asked } = serving();
    const { get } = yield* host({ snapshots: [source] });

    for (const path of [start, "rows/one?snapshot=materialized"]) {
      const response = yield* get(path);
      expect(response.status).toBe(200);
      expect(response.headers.get("content-type")).toBe("application/json");
      expect(response.headers.get("stream-next-offset")).toBe(at);
      expect(response.headers.get("stream-up-to-date")).toBe("true");
      expect(response.headers.get("stream-closed")).toBeNull();
      expect(response.headers.get("stream-cursor")).toBeNull();
      expect(response.headers.get("cache-control")).toBe("private, no-cache");
      expect(response.headers.get("etag")).toBe(`"${btoa("/ds/rows/one")}:snapshot:${at}"`);
      expect(response.headers.get("x-content-type-options")).toBe("nosniff");

      // Compare with the bytes that the State codec writes for the same events.
      const upsert = yield* Schema.encodeEffect(
        Schema.fromJsonString(DurableState.changeCodec({ type: "card", schema: Schema.Unknown })),
      )({ type: "card", key: "a", value, headers: { operation: "upsert" } });

      expect(yield* text(response)).toBe(
        `[{"headers":{"control":"snapshot-start"}},${upsert},{"headers":{"control":"snapshot-end"}}]`,
      );
    }

    expect(asked).toEqual(["rows/one", "rows/one"]);
  }),
);

it.live("a public mount gives a public snapshot that a cache must revalidate", () =>
  Effect.gen(function* () {
    const { get } = yield* host({ snapshots: [serving().source], cacheVisibility: "public" });
    expect((yield* get(start)).headers.get("cache-control")).toBe("public, no-cache");
  }),
);

it.live("a matching ETag answers 304, and one of an ordinary page does not", () =>
  Effect.gen(function* () {
    const { get } = yield* host({ snapshots: [serving().source] });
    const etag = (yield* get(start)).headers.get("etag") ?? "";
    const same = yield* get(start, { headers: { "if-none-match": etag } });
    expect(same.status).toBe(304);
    expect(same.headers.get("etag")).toBe(etag);
    expect(same.headers.get("cache-control")).toBe("private, no-cache");
    expect(yield* text(same)).toBe("");

    const page = (yield* get("rows/one?offset=-1")).headers.get("etag") ?? "";
    expect(page).not.toBe(etag);
    expect((yield* get(start, { headers: { "if-none-match": page } })).status).toBe(200);
  }),
);

it.live("a long poll from the start gets the snapshot and a cursor", () =>
  Effect.gen(function* () {
    const { get } = yield* host({ snapshots: [serving().source] });
    const response = yield* get(`${start}&live=long-poll`);
    expect(response.status).toBe(200);
    expect(response.headers.get("stream-next-offset")).toBe(at);
    expect(response.headers.get("stream-cursor")).toMatch(/^\d+$/);
    expect(yield* json(response)).toHaveLength(3);
  }),
);

it.live("every other read is an ordinary read, and no source runs", () =>
  Effect.gen(function* () {
    const { source, asked } = serving();
    const { get } = yield* host({ snapshots: [source] });
    expect(yield* json(yield* get("rows/one?offset=-1"))).toEqual(history);
    expect(yield* json(yield* get("rows/one?offset=-1&snapshot=other"))).toEqual(history);

    const zero = "0000000000000000_0000000000000000";
    expect(yield* json(yield* get(`rows/one?offset=${zero}&snapshot=materialized`))).toEqual(
      history,
    );
    expect(yield* json(yield* get("rows/one?offset=now&snapshot=materialized"))).toEqual([]);

    const sse = yield* get(`${start}&live=sse`);
    expect(sse.headers.get("content-type")).toBe("text/event-stream");
    yield* Effect.promise(() => sse.body?.cancel() ?? Promise.resolve());
    expect((yield* get(`${start}&live=websocket`)).status).toBe(426);
    expect((yield* get("rows/one?live=long-poll&snapshot=materialized")).status).toBe(400);
    expect((yield* get(`${start}&cursor=bad`)).status).toBe(400);
    expect((yield* get("rows/one?offset=bad&snapshot=materialized")).status).toBe(400);

    const head = yield* get(start, { method: "HEAD" });
    expect(head.headers.get("cache-control")).toBe("no-store");
    expect(asked).toEqual([]);
  }),
);

it.live("no source, or no snapshot from any source, gives the ordinary read", () =>
  Effect.gen(function* () {
    const none = recording(Effect.succeedNone);
    const plain = yield* (yield* host({})).get("rows/one?offset=-1");

    for (const snapshots of [undefined, [], [none.source, none.source]]) {
      const { get } = yield* host(snapshots === undefined ? {} : { snapshots });
      const response = yield* get(start);
      expect(yield* json(response)).toEqual(history);
      expect(response.headers.get("etag")).toBe(plain.headers.get("etag"));
      expect(response.headers.get("cache-control")).toBe(plain.headers.get("cache-control"));
    }

    expect(none.asked).toHaveLength(2);

    // A later source can answer.
    const { get } = yield* host({ snapshots: [none.source, serving().source] });
    expect((yield* get(start)).headers.get("stream-next-offset")).toBe(at);
  }),
);

it.live("a source that fails is logged, and the ordinary read answers", () =>
  Effect.gen(function* () {
    for (const fault of [
      new StorageFault({ operation: "test", message: "database is locked", isRetryable: true }),
      new TransportFault({ operation: "test", reason: "request", message: "lost" }),
    ]) {
      const logged: Array<readonly [string, unknown]> = [];

      const { get } = yield* host(
        { snapshots: [{ snapshot: () => Effect.fail(fault) }] },
        Logger.layer([
          Logger.make((options) => {
            logged.push([options.logLevel, [options.message].flat()]);
          }),
        ]),
      );

      expect(yield* json(yield* get(start))).toEqual(history);
      expect(logged).toEqual([["Warn", [expect.stringContaining("rows/one"), fault]]]);
    }
  }),
);

it.live("an interrupted request interrupts the source and does not fall back", () =>
  Effect.gen(function* () {
    const running = yield* Deferred.make<void>();
    const stopped = yield* Deferred.make<Exit.Exit<unknown, unknown>>();

    const { get, touches } = yield* host({
      snapshots: [
        {
          snapshot: () =>
            Deferred.succeed(running, undefined).pipe(
              Effect.andThen(Effect.never),
              Effect.onExit((exit) => Deferred.succeed(stopped, exit)),
            ),
        },
      ],
    });

    // oxlint-disable-next-line effecttsgo/abort-controller-in-effect -- The test is the client that drops the request.
    const abort = new AbortController();
    const request = yield* Effect.forkChild(get(start, { signal: abort.signal }));
    yield* Deferred.await(running);
    abort.abort();
    const exit = yield* Deferred.await(stopped);
    expect(Exit.hasInterrupts(exit)).toBe(true);
    yield* Fiber.interrupt(request);
    // Only the read of the tail ran, so there was no ordinary read.
    expect(touches).toHaveLength(1);
  }),
);

it.live("no source is asked about a stream that is missing, removed or not on the mount", () =>
  Effect.gen(function* () {
    const { source, asked } = serving();
    const { get } = yield* host({ snapshots: [source], access: "full" });
    expect((yield* get("rows/missing?offset=-1&snapshot=materialized")).status).toBe(404);
    // `Private` exists in storage, but this mount does not serve it.
    expect((yield* get("private?offset=-1&snapshot=materialized")).status).toBe(404);
    yield* get("rows/one", { method: "DELETE" });
    expect([404, 410]).toContain((yield* get(start)).status);
    expect(asked).toEqual([]);
  }),
);

it.live("a snapshot read renews a sliding TTL unless Stream-Touch is false", () =>
  Effect.gen(function* () {
    const { get, touches } = yield* host({ snapshots: [serving().source] });
    yield* get(start);
    yield* get(start, { headers: { "stream-touch": "false" } });
    expect(touches).toEqual([undefined, false]);
  }),
);
