/* oxlint-disable effecttsgo/experimental-api-usage -- Test the pinned experimental Effect UI API. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete in-memory host. */
/** `Live.Query` and `Live.Mutation` over values declared with `Sync.query` and `Sync.mutation`. */
import { Command, Component, Query, UiSchema } from "effect/ui";
import { Html } from "effect/ui/html";
import { HtmlLocator, HtmlPlay } from "effect/ui/html/testing";
import { TestHost } from "effect/ui/testing";
import { DurableState, Frontier, Streamsy } from "@streamsy/core";
import { View } from "@streamsy/views";
import { Array, Effect, Layer, Option, Schema, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";
import { expect, expectTypeOf, test } from "vitest";
import { Live } from "../src/effect-ui/testing.ts";
import { Sync } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String });

class Items extends Streamsy.state<Items>()("LiveShared/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const params = { workspace: "a" };

const address = Items.address(params);

class Refused extends Schema.TaggedError<Refused, { readonly brand: unique symbol }>()(
  "LiveSharedRefused",
  { why: Schema.String },
) {}

// Headless declarations. Effect UI wraps the same values below.
const listItems = Sync.query({
  name: "LiveShared/listItems",
  args: Items.paramCodecs,
  view: View.from(Items, "item"),
});

let declaredSends = 0;

const saveItem = Sync.mutation({
  name: "LiveShared/saveItem",
  args: { ...Items.paramCodecs, id: Schema.String },
  error: Refused,
  optimistic: (tx, { workspace, id }) => tx.at(Items, { workspace }).item.upsert({ id }),
  send: ({ workspace, id }, { txid }) =>
    Effect.gen(function* () {
      declaredSends++;
      const state = yield* Items;

      const offset = yield* state
        .at({ workspace })
        .append(
          DurableState.changes(
            Items.address({ workspace }),
            [DurableState.upsert("item", { id })],
            { txid },
          ),
        );

      return Frontier.token(Items.address({ workspace }), offset);
    }).pipe(Effect.orDie),
});

const clearItem = Sync.mutation({
  name: "LiveShared/clearItem",
  error: Schema.Never,
  optimistic: (tx) => tx.at(Items, params).item.delete("i1"),
  send: (_args, { txid }) =>
    Effect.gen(function* () {
      const state = yield* Items;

      const offset = yield* state
        .at(params)
        .append(DurableState.changes(address, [DurableState.remove("item", "i1")], { txid }));

      return Frontier.token(address, offset);
    }).pipe(Effect.orDie),
});

class ListShared extends Live.Query<ListShared>()("LiveShared/List", { query: listItems }) {}

class SaveShared extends Live.Mutation<SaveShared>()("LiveShared/Save", { mutation: saveItem }) {
  static readonly layer = this.toLayer();
}

class ClearShared extends Live.Mutation<ClearShared>()("LiveShared/Clear", {
  mutation: clearItem,
}) {
  static readonly layer = this.toLayer();
}

const settle = Effect.gen(function* () {
  yield* Sync.settled;

  for (let i = 0; i < 20; i++) yield* Effect.yieldNow;
});

const seed = Effect.gen(function* () {
  const state = yield* Items;
  yield* state.at(params).create();
  yield* state
    .at(params)
    .append(DurableState.changes(address, [DurableState.upsert("item", { id: "i1" })]));
});

const memory = Live.layerMemory({ streams, queries: [ListShared] });

const ids = (result: Sync.Result<ReadonlyArray<{ readonly id: string }>> | undefined) =>
  result === undefined ? undefined : Array.map(result.rows, ({ id }) => id);

test("one Sync.query value serves engine.watch and a Live.Query with the same rows", () =>
  Effect.gen(function* () {
    yield* seed;
    const engine = yield* Sync.Engine;
    const list = yield* ListShared;
    const headless: Array<Sync.Result<ReadonlyArray<{ readonly id: string }>>> = [];
    const ui: Array<Sync.Result<ReadonlyArray<{ readonly id: string }>>> = [];

    yield* engine.watch(listItems, params).pipe(
      Stream.runForEach((result) => Effect.sync(() => void headless.push(result))),
      Effect.forkScoped,
    );
    yield* list(params).pipe(
      Stream.runForEach((result) => Effect.sync(() => void ui.push(result))),
      Effect.forkScoped,
    );
    yield* settle;

    expect(ids(headless.at(-1))).toEqual(["i1"]);
    expect(ids(ui.at(-1))).toEqual(["i1"]);

    const state = yield* Items;
    yield* state
      .at(params)
      .append(DurableState.changes(address, [DurableState.upsert("item", { id: "i2" })]));
    yield* settle;

    expect(ids(headless.at(-1))).toEqual(["i1", "i2"]);
    expect(ids(ui.at(-1))).toEqual(ids(headless.at(-1)));
    // Both read the same engine entry, so they see the same result.
    expect(ui.at(-1)).toBe(headless.at(-1));
  }).pipe(Effect.provide(Layer.merge(memory, Query.layer())), Effect.scoped, Effect.runPromise));

const Message = UiSchema.TaggedEnum({
  Save: {},
  Clear: {},
  Done: {},
  Failed: { tag: Schema.String },
});

const writer = Html.component({
  name: "LiveSharedWriter",
  model: Schema.Struct({ message: Schema.String }),
  message: Message,
}).make({
  init: () => ({ message: "" }),
  update: {
    Save: ($) =>
      $.run(
        Command.match(SaveShared.make({ workspace: "a", id: "i2" }), {
          onSuccess: () => Message.Done(),
          onFailure: (error) => Message.Failed({ tag: error._tag }),
        }),
      ),
    // The Command of a declaration without args takes no arguments.
    Clear: ($) =>
      $.run(
        Command.match(ClearShared.make(), {
          onSuccess: () => Message.Done(),
          onFailure: (error) => Message.Failed({ tag: error._tag }),
        }),
      ),
    Done: ($) => $.evolve({ message: "Done" }),
    Failed: ($, { tag }) => $.evolve({ message: `Failed:${tag}` }),
  },
  view: (h, model) =>
    h.div.children(
      h.button.on("click", Message.Save()).children("Save"),
      h.button.on("click", Message.Clear()).children("Clear"),
      model.message,
    ),
});

/** Mount the writer over `Live.layerMemory` with the given mutation layers. */
const mount = (mutations: Layer.Layer<SaveShared | ClearShared, never, Sync.Engine | Items>) =>
  Effect.gen(function* () {
    let services:
      | {
          engine: Sync.Engine["Service"];
          host: Sync.MemoryHost["Service"];
          state: Items["Service"];
        }
      | undefined;

    const record = Layer.effectDiscard(
      Effect.gen(function* () {
        yield* seed;
        services = {
          engine: yield* Sync.Engine,
          host: yield* Sync.MemoryHost,
          state: yield* Items,
        };
      }).pipe(Effect.orDie),
    );

    const play = yield* HtmlPlay.make(
      Component.provide(writer, Layer.merge(record, mutations).pipe(Layer.provideMerge(memory))),
      {},
    );

    if (services === undefined) return yield* Effect.die(new Error("The writer did not build"));

    const { engine, host, state } = services;

    const rows = Effect.gen(function* () {
      yield* Effect.provideService(settle, Sync.MemoryHost, host);
      const result = yield* Stream.runHead(engine.watch(listItems, params));

      return Option.map(result, ids);
    });

    return { play, engine, rows, state };
  });

const run = <A, E>(effect: Effect.Effect<A, E, TestHost.TestHost | Scope.Scope>) =>
  effect.pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(TestHost.layer(), TestClock.layer())),
    Effect.runPromise,
  );

const saveButton = HtmlLocator.role("button", { name: "Save" });

const clearButton = HtmlLocator.role("button", { name: "Clear" });

test("Live.Mutation over a Sync.mutation runs the declaration's send with toLayer()", () =>
  run(
    Effect.gen(function* () {
      declaredSends = 0;
      const app = yield* mount(Layer.merge(SaveShared.layer, ClearShared.layer));

      yield* app.play.click(saveButton);
      yield* app.rows;
      expect(app.play.root.text()).toContain("Done");

      // Headless code mutates with the same value.
      yield* app.engine
        .mutate(saveItem, { workspace: "a", id: "i3" })
        .pipe(Effect.provideService(Items, app.state));

      expect(declaredSends).toBe(2);
      expect(yield* app.rows).toEqual(Option.some(["i1", "i2", "i3"]));
    }),
  ));

test("Live.Mutation over a Sync.mutation uses a replaced send, and the refusal reaches the Command", () =>
  run(
    Effect.gen(function* () {
      declaredSends = 0;
      const replaced: Array<string> = [];

      const save = SaveShared.toLayer(({ id }) =>
        Effect.gen(function* () {
          replaced.push(id);

          return yield* new Refused({ why: "replaced" });
        }),
      );

      const app = yield* mount(Layer.merge(save, ClearShared.layer));

      yield* app.play.click(saveButton);
      // The refusal reverted the optimistic row.
      expect(yield* app.rows).toEqual(Option.some(["i1"]));
      expect(app.play.root.text()).toContain("Failed:LiveSharedRefused");
      expect(replaced).toEqual(["i2"]);
      expect(declaredSends).toBe(0);
    }),
  ));

test("a Sync.mutation without args gives a Command with no arguments", () =>
  run(
    Effect.gen(function* () {
      const app = yield* mount(Layer.merge(SaveShared.layer, ClearShared.layer));
      expect(yield* app.rows).toEqual(Option.some(["i1"]));

      yield* app.play.click(clearButton);
      expect(yield* app.rows).toEqual(Option.some([]));
      expect(app.play.root.text()).toContain("Done");
    }),
  ));

test("the shared forms take their types from the declarations", () => {
  type Row = { readonly id: string };

  // The query's arguments and rows come from the Sync.query value.
  expectTypeOf<Parameters<ListShared["Service"]>[0]>().toEqualTypeOf<{
    readonly workspace: string;
  }>();
  expectTypeOf<ReturnType<ListShared["Service"]>>().toExtend<
    Stream.Stream<Sync.Result<ReadonlyArray<Row>>, unknown, unknown>
  >();
  expectTypeOf(ListShared.liveLayer).toEqualTypeOf<Layer.Layer<ListShared, never, Sync.Engine>>();

  // The Command's arguments come from the codecs, its errors from the refusal schema.
  expectTypeOf<Parameters<SaveShared["Service"]>[0]>().toEqualTypeOf<{
    readonly workspace: string;
    readonly id: string;
  }>();
  expectTypeOf<(typeof SaveShared)["error"]["Type"]>().toEqualTypeOf<Refused | Sync.MutateError>();

  // `toLayer()` requires the services of the declaration's send, and not Scope.
  expectTypeOf(SaveShared.layer).toEqualTypeOf<
    Layer.Layer<SaveShared, never, Sync.Engine | Items>
  >();

  // A send that requires nothing but Scope gives a layer that requires only the engine.
  const noop = Sync.mutation({
    name: "LiveShared/noop",
    error: Schema.Never,
    optimistic: () => {},
    send: () => Effect.asVoid(Scope.Scope),
  });

  class Noop extends Live.Mutation<Noop>()("LiveShared/Noop", { mutation: noop }) {}

  expectTypeOf(Noop.toLayer()).toEqualTypeOf<Layer.Layer<Noop, never, Sync.Engine>>();

  // `toLayer(send)` takes a send with the declaration's argument type.
  const replaced = SaveShared.toLayer((args) =>
    Effect.gen(function* () {
      expectTypeOf(args).toEqualTypeOf<{ readonly workspace: string; readonly id: string }>();
      yield* Scope.Scope;
    }),
  );

  expectTypeOf(replaced).toEqualTypeOf<Layer.Layer<SaveShared, never, Sync.Engine>>();

  // A declaration without args gives a Command with no arguments.
  expectTypeOf<Parameters<typeof ClearShared.make>>().toEqualTypeOf<
    // oxlint-disable-next-line typescript/no-generated-empty-object-type -- The args of a Command without codecs.
    [args?: {}]
  >();
  expectTypeOf<(typeof ClearShared)["error"]["Type"]>().toEqualTypeOf<Sync.MutateError>();

  // @ts-expect-error The `{ query }` form takes a Sync.query value, not a mutation.
  Live.Query<ListShared>()("LiveShared/Wrong", { query: saveItem });
});
