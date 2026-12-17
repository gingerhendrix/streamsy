/* oxlint-disable effecttsgo/strict-effect-provide, effecttsgo/async-function -- Each test owns a complete host and its client. */
/**
 * A cold start of the engine over `RemoteStreams` with `snapshot: "materialized"`. The server
 * serves the State stream from its StateTable. The engine has no code for the option.
 */
import { DurableState, Streamsy } from "@streamsy/core";
import { Http, RemoteStreams } from "@streamsy/http";
import { StateTable } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import { View } from "@streamsy/views";
import { Array, Context, Effect, Layer, Option, Schema, Stream } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse, HttpRouter } from "effect/http";
import { expect, test } from "vitest";
import { Sync } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String, total: Schema.Finite });

class Items extends Streamsy.state<Items>()("SyncSnapshot/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const { id } = Items.address(params);

const all = Sync.query({
  name: "all",
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
});

const upsert = (key: string, total: number) => DurableState.upsert("item", { id: key, total });

const decodeItems = Schema.decodeEffect(Schema.fromJsonString(Schema.Array(Schema.Json)));

interface Read {
  readonly query: string;
  readonly etag: string | null;
  readonly messages: number;
}

/** Start an engine on a stream with history, then follow live changes. Returns the HTTP reads. */
const coldStart = (options: {
  readonly snapshots: boolean;
  readonly client: Pick<RemoteStreams.Options, "snapshot">;
}) =>
  Effect.gen(function* () {
    const storage = yield* Layer.build(
      Layer.effectDiscard(StateTable.migrate).pipe(
        Layer.provideMerge(
          BunStorage.layer(streams, {
            client: { filename: ":memory:" },
            longPollTimeoutMs: 20_000,
          }),
        ),
      ),
    );

    const items = Context.get(storage, Items).at(params);
    yield* items.create();

    const write = (...entries: Array.NonEmptyArray<DurableState.Entry<typeof Items.collections>>) =>
      items.append(DurableState.changes(Items, entries));

    for (let total = 0; total < 50; total += 1) yield* write(upsert("busy", total));

    yield* write(upsert("gone", 1), DurableState.remove("item", "gone"), upsert("kept", 1));

    const web = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(streams, {
            prefix: "/ds",
            access: "read",
            snapshots: options.snapshots ? [StateTable.snapshots(StateTable.define(Items))] : [],
          }).pipe(HttpRouter.provideRequest(Layer.succeedContext(storage))),
          { disableLogger: true },
        ),
      ),
      (edge) => Effect.promise(() => edge.dispose()),
    );

    const reads: Array<Read> = [];

    const client = HttpClient.make((request, _url, signal) =>
      Effect.gen(function* () {
        const input = yield* HttpClientRequest.toWeb(request, { signal });
        const response = yield* Effect.promise(() => web.handler(input));
        const body = response.status === 200 ? yield* Effect.promise(() => response.text()) : "";

        if (input.method === "GET")
          reads.push({
            query: new URL(input.url).search,
            etag: response.headers.get("etag"),
            messages: body === "" ? 0 : (yield* decodeItems(body)).length,
          });

        return HttpClientResponse.fromWeb(
          request,
          new Response(body === "" ? null : body, {
            status: response.status,
            headers: response.headers,
          }),
        );
      }).pipe(Effect.orDie),
    );

    const context = yield* Layer.build(
      Sync.layer({ streams }).pipe(
        Layer.provide(
          RemoteStreams.layer(streams, { baseUrl: "http://host/ds", ...options.client }),
        ),
        Layer.provide(Layer.succeed(HttpClient.HttpClient, client)),
      ),
    );

    const entry = yield* Context.get(context, Sync.Engine).entry(all, params);

    /** The rows of the first result at `offset`. */
    const rowsAt = (offset: string) =>
      entry.results.pipe(
        Stream.filter((result) => result.offsets[id] === offset),
        Stream.runHead,
        Effect.map(
          (result) => new Map(Array.map(Option.getOrThrow(result).rows, (r) => [r.id, r.total])),
        ),
      );

    const tail = (yield* items.head()).offset;
    expect(yield* rowsAt(tail)).toEqual(
      new Map([
        ["busy", 49],
        ["kept", 1],
      ]),
    );

    const updated = yield* write(upsert("busy", 50), DurableState.remove("item", "kept"));
    expect(yield* rowsAt(updated.offset)).toEqual(new Map([["busy", 50]]));
    const added = yield* write(upsert("new", 1));
    expect(yield* rowsAt(added.offset)).toEqual(
      new Map([
        ["busy", 50],
        ["new", 1],
      ]),
    );

    return { reads, tail };
  }).pipe(Effect.scoped, Effect.runPromise);

test("a cold start applies the snapshot, then follows live changes from its offset", async () => {
  const { reads, tail } = await coldStart({
    snapshots: true,
    client: { snapshot: "materialized" },
  });

  // Two rows between the controls, in place of 53 messages.
  expect(reads[0]).toMatchObject({ query: "?offset=-1&snapshot=materialized", messages: 4 });
  expect(reads[0]?.etag).toContain(`:snapshot:${tail}`);
  expect(reads[1]?.query).toContain(`offset=${tail}`);

  // No later read asks for a snapshot.
  for (const read of reads.slice(1)) expect(read.query).not.toContain("snapshot");
});

test("a server without sources gives the same rows from the history", async () => {
  const { reads } = await coldStart({ snapshots: false, client: { snapshot: "materialized" } });
  expect(reads[0]).toMatchObject({ query: "?offset=-1&snapshot=materialized", messages: 53 });
});
