/* oxlint-disable effecttsgo/experimental-api-usage -- Test the pinned experimental Effect UI API. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
import { Query } from "effect/ui";
import { DurableState, MemoryStorage, Streamsy } from "@streamsy/core";
import { View } from "@streamsy/views";
import { Effect, Layer, Schema } from "effect";
import { TestClock } from "effect/testing";
import { expect, expectTypeOf, test } from "vitest";
import { type CommitDiagnostics, makeEngine } from "../src/engine.ts";
import { Live } from "../src/effect-ui/index.ts";
import { Sync } from "../src/index.ts";

const Item = Schema.Struct({ id: Schema.String });

class Items extends Streamsy.state<Items>()("LiveAdapter/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

class ListItems extends Live.Query<ListItems>()("LiveAdapter/List", {
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
}) {}

test("Live.adapter serves Live.Query and Live.Status over an engine built with makeEngine and instrumentation", () =>
  Effect.gen(function* () {
    const commits: CommitDiagnostics[] = [];

    const made = yield* makeEngine(
      { streams },
      { onCommit: (commit) => void commits.push(commit) },
      true,
    );

    const state = yield* Items;
    yield* state.at(params).create();
    yield* state
      .at(params)
      .append(
        DurableState.changes(Items.address(params), [DurableState.upsert("item", { id: "i1" })]),
      );

    const adapter = Live.adapter({ queries: [ListItems] });

    expectTypeOf(adapter).toEqualTypeOf<Layer.Layer<Live.Status | ListItems, never, Sync.Engine>>();

    const layer = adapter.pipe(
      Layer.provide(Layer.succeed(Sync.Engine, made.service)),
      Layer.merge(Query.layer()),
    );

    const [result, status] = yield* Effect.all([ListItems.get(params), Live.Status.get({})]).pipe(
      Effect.provide(layer),
    );

    expect(result.rows).toEqual([{ id: "i1" }]);
    expect(status.online).toBe(true);
    // The instrumentation sees the commits of the engine that the adapter serves.
    expect(commits.length).toBeGreaterThan(0);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(MemoryStorage.layer(streams), TestClock.layer())),
    Effect.runPromise,
  ));
