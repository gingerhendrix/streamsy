/* oxlint-disable effecttsgo/strict-effect-provide -- The test owns a complete host and its client. */
import { expect, test } from "vitest";
import { Array, Context, Effect, Layer, Option, Schema, Stream } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse, HttpRouter } from "effect/http";
import { DurableState, MemoryStorage, Streamsy } from "@streamsy/core";
import { Http, RemoteStreams } from "@streamsy/http";
import { StateTable } from "@streamsy/projection";
import { View } from "@streamsy/views";

class Items extends Streamsy.state<Items>()("LiveSnapshot/Items", "items", {
  collections: {
    item: { schema: Schema.Struct({ id: Schema.String, total: Schema.Finite }), key: "id" },
  },
}) {}

const group = Streamsy.group(Items);

const reader = View.live({ id: "live-snapshot", views: { items: View.from(Items, "item") } });

const upsert = (id: string, total: number) => DurableState.upsert("item", { id, total });

test("a live view starts from a remote snapshot and follows live changes", () =>
  Effect.gen(function* () {
    const storage = yield* Layer.build(MemoryStorage.layer(group));
    const items = Context.get(storage, Items).singleton;
    yield* items.create();

    const write = (...entries: Array.NonEmptyArray<DurableState.Entry<typeof Items.collections>>) =>
      items.append(DurableState.changes(Items, entries));

    for (let total = 0; total < 10; total += 1) yield* write(upsert("a", total));

    const web = yield* Effect.acquireRelease(
      Effect.sync(() =>
        HttpRouter.toWebHandler(
          Http.routes(group, {
            access: "read",
            snapshots: [StateTable.snapshots(StateTable.define(Items))],
          }).pipe(HttpRouter.provideRequest(Layer.succeedContext(storage))),
          { disableLogger: true },
        ),
      ),
      (edge) => Effect.promise(() => edge.dispose()),
    );

    let snapshots = 0;

    const client = HttpClient.make((request, _url, signal) =>
      Effect.gen(function* () {
        const input = yield* HttpClientRequest.toWeb(request, { signal });
        const response = yield* Effect.promise(() => web.handler(input));

        if (response.headers.get("etag")?.includes(":snapshot:") === true) snapshots += 1;

        return HttpClientResponse.fromWeb(request, response);
      }).pipe(Effect.orDie),
    );

    const remote = yield* Layer.build(
      RemoteStreams.layer(group, { baseUrl: "http://host", snapshot: "materialized" }).pipe(
        Layer.provide(Layer.succeed(HttpClient.HttpClient, client)),
      ),
    );

    const live = yield* reader.open().pipe(Effect.provideContext(remote));

    const showing = (expected: ReadonlyArray<{ readonly id: string; readonly total: number }>) =>
      live.snapshots.pipe(
        Stream.filter((value) => JSON.stringify(value.rows.items) === JSON.stringify(expected)),
        Stream.runHead,
        Effect.map(Option.isSome),
      );

    yield* live.caughtUp;
    expect((yield* live.snapshot).rows.items).toEqual([{ id: "a", total: 9 }]);
    expect(snapshots).toBeGreaterThan(0);
    yield* write(upsert("b", 1), DurableState.remove("item", "a"));
    expect(yield* showing([{ id: "b", total: 1 }])).toBe(true);
  }).pipe(Effect.scoped, Effect.runPromise));
