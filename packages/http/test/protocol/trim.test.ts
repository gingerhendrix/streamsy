/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
/** A trimmed stream over HTTP: the `410` of each transport, and the caching of a new start. */
import { expect, it } from "@effect/vitest";
import { Array, Context, Effect, Layer, Schema, Stream } from "effect";
import { HttpClient, HttpClientResponse, HttpRouter } from "effect/http";
import { MemoryStorage, Offset, OffsetGone, StreamId } from "@streamsy/core";
import { type Reader, StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import type { StreamsFault } from "@streamsy/core";
import { routes } from "../../src/adapter.ts";
import { RemoteStreams } from "../../src/index.ts";
import { ShutdownSignal, makeShutdownSignal } from "../../src/protocol/shutdown-signal.ts";

const id = StreamId.make("notes");

const contentType = "application/json";

const offsetAt = (sequence: number, sub = 0) =>
  Offset.make(`${String(sequence).padStart(16, "0")}_${String(sub).padStart(16, "0")}`);

/** The trim point of the trim through message 3: just after message 2. */
const trimPoint = offsetAt(2, 1);

const body = (...numbers: ReadonlyArray<number>) =>
  new TextEncoder().encode(JSON.stringify(numbers));

interface HostOptions {
  readonly cacheVisibility?: "private" | "public";
  readonly decorate?: (reader: Reader<StreamsFault>) => Partial<Reader<StreamsFault>>;
}

/** A host with the stream `notes` of the messages 1 to 5, trimmed through 3. */
const trimmedHost = ({ decorate, ...options }: HostOptions = {}) =>
  Effect.gen(function* () {
    const local = yield* Layer.build(MemoryStorage.layerProtocol());
    const writer = Context.get(local, StreamsWriter);
    const live = Context.get(local, StreamsReader);
    const calls: Array<string> = [];
    const signal = yield* makeShutdownSignal;

    const reader = StreamsReader.of({
      ...live,
      head: (stream) => {
        calls.push("head");

        return live.head(stream);
      },
      ...decorate?.(live),
    });

    yield* writer.create(id, { contentType });
    yield* writer.append(id, { contentType, data: body(1, 2, 3, 4, 5) });
    yield* writer.trim(id, { through: offsetAt(3) });

    const edge = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          routes(options).pipe(
            Layer.provideMerge(
              Layer.succeedContext(
                local.pipe(Context.add(StreamsReader, reader), Context.add(ShutdownSignal, signal)),
              ),
            ),
          ),
          { disableLogger: true },
        ),
      ),
      (acquired) => Effect.promise(() => acquired.dispose()),
    );

    const get = (query: string, headers: Record<string, string> = {}) =>
      Effect.promise(() => edge.handler(new Request(`http://x/notes${query}`, { headers })));

    return { calls, edge, get, signal, writer };
  });

const names = (response: Response) => Array.fromIterable(response.headers.keys());

const text = (response: Response) => Effect.promise(() => response.text());

it.live("every transport answers 410 with the trim point, and SSE before any 200", () =>
  Effect.gen(function* () {
    const { calls, get } = yield* trimmedHost();

    for (const live of ["", "&live=long-poll", "&live=sse"])
      for (const offset of [offsetAt(0), offsetAt(2)]) {
        const response = yield* get(`?offset=${offset}${live}`);
        expect(response.status).toBe(410);
        expect(response.headers.get("stream-earliest-offset")).toBe(trimPoint);
        expect(response.headers.get("cache-control")).toBe("no-store");
      }

    const missing = yield* Effect.flatMap(trimmedHost(), (host) =>
      Effect.promise(() => host.edge.handler(new Request("http://x/missing?offset=-1&live=sse"))),
    );

    expect(missing.status).toBe(404);
    expect(calls).toEqual([]);
  }),
);

it.live("a read from the start is revalidated, and another read keeps its caching", () =>
  Effect.gen(function* () {
    for (const visibility of ["private", "public"] as const) {
      const { get } = yield* trimmedHost({ cacheVisibility: visibility });

      for (const query of ["", "?offset=-1", "?offset=-1&live=long-poll"]) {
        const response = yield* get(query);
        expect(response.status).toBe(200);
        expect(yield* text(response)).toBe("[4,5]");
        expect(response.headers.get("cache-control")).toBe(`${visibility}, no-cache`);
        const etag = response.headers.get("etag");
        expect(etag).not.toBeNull();

        const again = yield* get(query, { "if-none-match": etag ?? "" });
        expect(again.status).toBe(304);
        expect(again.headers.get("cache-control")).toBe(`${visibility}, no-cache`);
      }

      const later = yield* get(`?offset=${offsetAt(4)}`);
      expect(yield* text(later)).toBe("[5]");
      expect(later.headers.get("cache-control")).toBe(
        `${visibility}, max-age=60, stale-while-revalidate=300`,
      );
      expect((yield* get("?offset=now")).headers.get("cache-control")).toBe("no-store");
    }
  }),
);

it.live("a read of a trimmed stream has the headers of any other read", () =>
  Effect.gen(function* () {
    const { edge, get, writer } = yield* trimmedHost();
    const other = StreamId.make("other");
    yield* writer.create(other, { contentType });
    yield* writer.append(other, { contentType, data: body(4, 5) });

    const plain = yield* Effect.promise(() => edge.handler(new Request("http://x/other")));
    expect(names(yield* get(""))).toEqual(names(plain));
  }),
);

it.live("an open SSE body ends when a trim passes its offset", () =>
  Effect.gen(function* () {
    const { get } = yield* trimmedHost({
      decorate: () => ({
        readNext: (stream, { offset }) =>
          Effect.fail(
            new OffsetGone({ id: stream, offset: Offset.make(offset), earliest: offsetAt(6) }),
          ),
      }),
    });

    const response = yield* get("?offset=-1&live=sse");
    expect(response.status).toBe(200);
    const frames = yield* text(response);
    expect(frames.match(/event: data/g)).toHaveLength(1);
    expect(frames).toContain(`"streamNextOffset":"${offsetAt(5)}"`);
  }),
);

it.live("a drained long poll from the start gives an offset that a trim has not passed", () =>
  Effect.gen(function* () {
    const { get, signal, writer } = yield* trimmedHost({
      // A poll that parked before the messages came, and did not wake yet.
      decorate: () => ({ readNext: () => Effect.never }),
    });

    yield* signal.drain(1000);

    // Messages are there, so the reply must not move the client past them.
    const messages = yield* get("?offset=-1&live=long-poll");
    expect(messages.status).toBe(200);
    expect(yield* text(messages)).toBe("[4,5]");
    expect(messages.headers.get("stream-next-offset")).toBe(offsetAt(5));

    yield* writer.trim(id, { through: offsetAt(5) });
    const none = yield* get("?offset=-1&live=long-poll");
    expect(none.status).toBe(204);
    const next = none.headers.get("stream-next-offset");
    expect(next).toBe(offsetAt(5));
    expect((yield* get(`?offset=${next}`)).status).toBe(200);
  }),
);

for (const live of ["long-poll", "sse"] as const)
  it.live(`${live}: a remote reader gets OffsetGone, starts again, and cannot trim`, () =>
    Effect.gen(function* () {
      const { edge } = yield* trimmedHost();

      const client = Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make((request, url) =>
          Effect.promise(() =>
            edge.handler(
              new Request(url.href, { method: request.method, headers: request.headers }),
            ),
          ).pipe(Effect.map((response) => HttpClientResponse.fromWeb(request, response))),
        ),
      );

      yield* Effect.gen(function* () {
        const reader = yield* StreamsReader;
        const writer = yield* StreamsWriter;

        for (const attempt of [
          reader.read(id, { offset: offsetAt(1) }),
          reader.readNext(id, { offset: offsetAt(1) }),
        ]) {
          const failure = yield* Effect.flip(attempt);
          expect(Schema.is(OffsetGone)(failure)).toBe(true);
          expect(failure).toMatchObject({ id, offset: offsetAt(1), earliest: trimPoint });
        }

        expect((yield* reader.read(id)).messages).toHaveLength(2);
        expect((yield* reader.readNext(id, { offset: "-1" })).messages).toHaveLength(2);

        expect(yield* Effect.flip(writer.trim(id, { through: offsetAt(5) }))).toMatchObject({
          _tag: "NotSupported",
          feature: "trim",
        });
        expect(
          yield* Effect.flip(
            writer.replace(id, { through: offsetAt(5), replace: () => Stream.empty }),
          ),
        ).toMatchObject({ _tag: "NotSupported", feature: "compact" });
      }).pipe(
        Effect.provide(
          RemoteStreams.layerProtocol({ baseUrl: "http://x", live }).pipe(Layer.provide(client)),
        ),
      );
    }),
  );
