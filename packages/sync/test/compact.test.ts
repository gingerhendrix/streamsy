/* oxlint-disable effecttsgo/strict-effect-provide, effecttsgo/global-fetch -- Each test owns a complete host over a real local HTTP server. */
/** A sync client whose position is below a compact, over HTTP and SQLite. */
import { DurableState, Offset, Streamsy } from "@streamsy/core";
import { Http, RemoteStreams } from "@streamsy/http";
import { listener } from "@streamsy/http/bun";
import { BunStorage } from "@streamsy/storage/bun";
import { View } from "@streamsy/views";
import { Array, Context, Effect, Layer, Option, Order, Schedule, Schema, Stream } from "effect";
import { FetchHttpClient, HttpServer } from "effect/http";
import { expect, test } from "vitest";
import { Sync } from "../src/index.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncCompact/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const all = Sync.query({ name: "all", args: Items.paramCodecs, view: View.from(Items, "item") });

const host = Http.serve(Http.routes(streams, { prefix: "/streams", access: "read" }), {
  disableLogger: true,
  disableListenLog: true,
}).pipe(
  // Small pages, so that the client also stops inside the stored snapshot.
  Layer.provideMerge(
    BunStorage.layer(streams, {
      client: { filename: ":memory:" },
      longPollTimeoutMs: 50,
      readLimit: 2,
    }),
  ),
  Layer.provideMerge(listener({ port: 0 })),
);

/** A fetch that fails while the link is down, and records the offset of each read. */
const makeLink = () => {
  const link = { down: false, offsets: new globalThis.Array<string>() };

  const request = (input: string | URL | Request, init?: RequestInit) => {
    if (link.down) return Promise.reject(new TypeError("the link is down"));
    const url = new URL(input instanceof Request ? input.url : input);
    const offset = url.searchParams.get("offset");

    if (offset !== null) link.offsets.push(offset);

    return fetch(input, init);
  };

  return { link, fetch: Object.assign(request, { preconnect: fetch.preconnect }) };
};

test("a client below the compact converges when it reconnects", () =>
  Effect.gen(function* () {
    const server = yield* Layer.build(host);
    const base = HttpServer.formatAddress(Context.get(server, HttpServer.HttpServer).address);
    const stream = Context.get(server, Items).at(params);

    const write = (entry: DurableState.Entry<typeof Items.collections>) =>
      stream.append(DurableState.changes(Items.address(params), [entry]));

    const put = (id: string, total: number) => write(DurableState.upsert("item", { id, total }));

    yield* stream.create();
    yield* put("changed", 1);
    yield* put("deleted", 1);
    const { offset: position } = yield* put("same", 1);
    const { link, fetch } = makeLink();

    const client = yield* Layer.build(
      Sync.layer({ streams, retry: { follow: Schedule.spaced("20 millis") } }).pipe(
        Layer.provide(RemoteStreams.layer(streams, { baseUrl: `${base}/streams` })),
        Layer.provide(FetchHttpClient.layer),
        Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch)),
      ),
    );

    const entry = yield* Context.get(client, Sync.Engine).entry(all, params);

    const shows = (expected: ReadonlyArray<string>) =>
      entry.results.pipe(
        Stream.map(({ rows }) =>
          Array.sort(
            Array.map(rows, (row) => `${row.id}=${row.total}`),
            Order.String,
          ),
        ),
        Stream.filter((rows) => JSON.stringify(rows) === JSON.stringify(expected)),
        Stream.runHead,
        Effect.map(Option.getOrThrow),
        Effect.timeout("10 seconds"),
      );

    yield* shows(["changed=1", "deleted=1", "same=1"]);
    link.down = true;
    // A long-poll that started before the link went down ends without data.
    yield* Effect.sleep("200 millis");

    yield* write(DurableState.remove("item", "deleted"));
    yield* put("changed", 2);
    const { offset: through } = yield* put("added", 1);
    yield* put("after", 1);
    expect(yield* stream.compact({ through })).toEqual({ removed: 6 });
    expect(Offset.compare(position, through)).toBeLessThan(0);

    link.offsets.length = 0;
    link.down = false;
    yield* shows(["added=1", "after=1", "changed=2", "same=1"]);
    expect(link.offsets[0]).toBe(position);
  }).pipe(Effect.scoped, Effect.runPromise));
