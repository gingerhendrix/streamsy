/**
 * L1: a trim or compact changes the page of a read from the start without moving
 * `nextOffset`. The ETag of that read carries the trim point, so a client or cache that
 * revalidates with the old ETag gets the new page and not a 304.
 */
import { expect, it } from "@effect/vitest";
import { Array, Context, Effect, Layer } from "effect";
import { HttpRouter } from "effect/http";
import { MemoryStorage, StreamId } from "@streamsy/core";
import { StreamsWriter } from "@streamsy/core/protocol";
import { routes } from "../../src/adapter.ts";

const contentType = "application/json";

const json = (numbers: ReadonlyArray<number>) => new TextEncoder().encode(JSON.stringify(numbers));

const change = (count: number) =>
  new TextEncoder().encode(
    JSON.stringify([
      { type: "issue", key: "a", value: { count }, headers: { operation: "upsert" } },
    ]),
  );

/** Every read from the start that answers with an ETag. */
const startQueries = ["", "?offset=-1", "?offset=-1&live=long-poll"];

const testHost = Effect.gen(function* () {
  const local = yield* Layer.build(MemoryStorage.layerProtocol({ longPollTimeoutMs: 20 }));

  const edge = yield* Effect.acquireRelease(
    Effect.sync(() =>
      HttpRouter.toWebHandler(routes().pipe(Layer.provideMerge(Layer.succeedContext(local))), {
        disableLogger: true,
      }),
    ),
    (acquired) => Effect.promise(() => acquired.dispose()),
  );

  const get = (path: string, etag?: string) =>
    Effect.promise(() =>
      edge.handler(
        new Request(`http://x/${path}`, {
          headers: etag === undefined ? {} : { "if-none-match": etag },
        }),
      ),
    );

  return { get, writer: Context.get(local, StreamsWriter) };
});

/** The ETag of each start read, checked to revalidate with 304 while nothing changes. */
const startEtags = (get: (path: string, etag?: string) => Effect.Effect<Response>, id: string) =>
  Effect.forEach(startQueries, (query) =>
    Effect.gen(function* () {
      const response = yield* get(`${id}${query}`);
      expect(response.status).toBe(200);
      const etag = response.headers.get("etag") ?? "";
      expect(etag).not.toBe("");
      expect((yield* get(`${id}${query}`, etag)).status).toBe(304);

      return etag;
    }),
  );

/** After the change, each old ETag gets the new page, whose own ETag revalidates again. */
const expectNewPage = (
  get: (path: string, etag?: string) => Effect.Effect<Response>,
  id: string,
  before: ReadonlyArray<string>,
  body: string,
) =>
  Effect.forEach(startQueries, (query, index) =>
    Effect.gen(function* () {
      const response = yield* get(`${id}${query}`, before[index]);
      expect(response.status).toBe(200);
      expect(yield* Effect.promise(() => response.text())).toBe(body);
      const etag = response.headers.get("etag") ?? "";
      expect(etag).not.toBe(before[index]);
      expect((yield* get(`${id}${query}`, etag)).status).toBe(304);
    }),
  );

it.live("a trim changes the ETag of a read from the start (L1)", () =>
  Effect.gen(function* () {
    const { get, writer } = yield* testHost;
    const id = StreamId.make("notes");
    yield* writer.create(id, { contentType });
    const first = yield* writer.append(id, { contentType, data: json([1]) });
    yield* writer.append(id, { contentType, data: json([2]) });

    const before = yield* startEtags(get, id);
    yield* writer.trim(id, { through: first.offset });

    yield* expectNewPage(get, id, before, "[2]");
  }),
);

it.live("a State compact changes the ETag of a read from the start (L1)", () =>
  Effect.gen(function* () {
    const { get, writer } = yield* testHost;
    const id = StreamId.make("state");
    yield* writer.create(id, { contentType });
    yield* writer.append(id, { contentType, data: change(1) });
    const second = yield* writer.append(id, { contentType, data: change(2) });
    yield* writer.append(id, { contentType, data: change(3) });

    const before = yield* startEtags(get, id);
    yield* writer.compact(id, { through: second.offset });

    const response = yield* get(id, before[0]);
    expect(response.status).toBe(200);
    yield* expectNewPage(get, id, before, yield* Effect.promise(() => response.text()));
  }),
);

it.live("a stream that was never trimmed keeps its ETag, and other reads ignore the trim", () =>
  Effect.gen(function* () {
    const { get, writer } = yield* testHost;
    const id = StreamId.make("plain");
    yield* writer.create(id, { contentType });
    const first = yield* writer.append(id, { contentType, data: json([1]) });
    const second = yield* writer.append(id, { contentType, data: json([2]) });
    yield* writer.append(id, { contentType, data: json([3]) });

    const plain = `"${btoa(`/${id}`)}:-1:`;
    const etags = yield* startEtags(get, id);
    expect(Array.every(etags, (etag) => etag.startsWith(plain))).toBe(true);

    const later = yield* get(`${id}?offset=${second.offset}`);
    const etag = later.headers.get("etag") ?? "";
    yield* writer.trim(id, { through: first.offset });

    const again = yield* get(`${id}?offset=${second.offset}`, etag);
    expect(again.status).toBe(304);
    expect(again.headers.get("etag") ?? etag).toBe(etag);
  }),
);
