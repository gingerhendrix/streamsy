/* oxlint-disable effecttsgo/experimental-api-usage -- Test the pinned experimental Effect UI API. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test owns a complete mounted runtime. */
import { Command, Component, Query, UiSchema } from "effect/ui";
import { Html } from "effect/ui/html";
import { HtmlLocator, HtmlPlay, HtmlScene } from "effect/ui/html/testing";
import { Locator, Story, TestHost } from "effect/ui/testing";
import {
  DurableState,
  Frontier,
  MemoryStorage,
  Offset,
  StreamGone,
  Streamsy,
  TransportFault,
} from "@streamsy/core";
import { View } from "@streamsy/views";
import {
  Array,
  Cause,
  Config,
  Deferred,
  Effect,
  Layer,
  Option,
  Order,
  Schedule,
  Schema,
  Stream,
} from "effect";
import { AsyncResult } from "effect/reactivity";
import { TestClock } from "effect/testing";
import { expect, expectTypeOf, test } from "vitest";
import { Live } from "../src/effect-ui/testing.ts";
import { MutationOutcomeUnknown, Sync, SyncStreamFault } from "../src/testing.ts";

const Item = Schema.Struct({ id: Schema.String, board: Schema.String });

class Items extends Streamsy.state<Items>()("LiveTest/Items", "items/:workspace", {
  params: { workspace: Schema.String },
  collections: { item: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Items);

const props = { workspace: "testing", board: "p1" };

const params = { workspace: props.workspace };

const address = Items.address(params);

const items = View.from(Items, "item");

class Board extends Live.Query<Board>()("LiveTest/Board", {
  args: { ...Items.paramCodecs, board: Schema.String },
  view: ({ board }) => items.where((item) => item.board.eq(board)),
  idleTimeToLive: 25,
}) {}

class Counts extends Live.Query<Counts>()("LiveTest/Counts", {
  args: Items.paramCodecs,
  view: () =>
    items.groupBy((item) => ({ board: item.board })).aggregate(() => ({ n: View.count() })),
  idleTimeToLive: 25,
}) {}

class Refusal extends Schema.TaggedError<Refusal, { readonly brand: unique symbol }>()(
  "LiveTestRefusal",
  {
    message: Schema.String,
  },
) {}

class Create extends Live.Mutation<Create>()("LiveTest/Create", {
  args: { id: Schema.String },
  error: Refusal,
  optimistic: (tx, { id }) => tx.at(Items, params).item.upsert({ id, board: props.board }),
}) {}

const boardMessage = UiSchema.TaggedEnum({ Unused: {} });

const boardPanel = Html.component({
  name: "LiveTestBoard",
  props: Schema.Struct({ workspace: Schema.String, board: Schema.String }),
  model: Schema.Struct({}),
  message: boardMessage,
  queries: { board: { query: Board, args: ({ props: queryProps }) => queryProps } },
}).make({
  init: () => ({}),
  update: { Unused: ($) => $.model },
  view: (h) =>
    h.div.on("click", boardMessage.Unused()).children(
      AsyncResult.isSuccess(h.queries.board)
        ? `[board@${h.queries.board.value.offsets[address.id]}/${h.queries.board.value.pending}]${Array.join(
            Array.map(h.queries.board.value.rows, ({ id }) => `{${id}}`),
            "",
          )}`
        : "Loading board",
    ),
});

const countPanel = Html.component({
  name: "LiveTestCounts",
  model: Schema.Struct({}),
  message: boardMessage,
  queries: { counts: { query: Counts, args: () => params } },
}).make({
  init: () => ({}),
  update: { Unused: ($) => $.model },
  view: (h) =>
    h.div
      .on("click", boardMessage.Unused())
      .children(
        AsyncResult.isSuccess(h.queries.counts)
          ? `[counts@${h.queries.counts.value.offsets[address.id]}/${h.queries.counts.value.pending}]${h.queries.counts.value.rows[0]?.n ?? 0}`
          : "Loading counts",
      ),
});

const WriterMessage = UiSchema.TaggedEnum({
  Add: {},
  Done: {},
  Rejected: { message: Schema.String },
});

const writer = Html.component({
  name: "LiveTestWriter",
  model: Schema.Struct({ message: Schema.String }),
  message: WriterMessage,
}).make({
  init: () => ({ message: "" }),
  update: {
    Add: ($) =>
      $.run(
        Command.match(Create.make({ id: "optimistic" }), {
          onSuccess: () => WriterMessage.Done(),
          onFailure: (error) => WriterMessage.Rejected({ message: error.message }),
        }),
      ),
    Done: ($) => $.evolve({ message: "Confirmed" }),
    Rejected: ($, { message }) => $.evolve({ message }),
  },
  view: (h, model) =>
    h.div.children(h.button.on("click", WriterMessage.Add()).children("Add"), model.message),
});

const AppMessage = UiSchema.TaggedEnum({ HideWriter: {}, HideQueries: {} });

const App = Html.component({
  name: "LiveTestApp",
  model: Schema.Struct({ showWriter: Schema.Boolean, showQueries: Schema.Boolean }),
  message: AppMessage,
  queries: { status: { query: Live.Status, args: () => ({}) } },
}).make({
  init: () => ({ showWriter: true, showQueries: true }),
  update: {
    HideWriter: ($) => $.evolve({ showWriter: false }),
    HideQueries: ($) => $.evolve({ showQueries: false }),
  },
  view: (h, model) =>
    h.main.children(
      AsyncResult.isSuccess(h.queries.status) &&
        `[${h.queries.status.value.online ? "online" : "offline"}:${h.queries.status.value.pending[0]?.state ?? "clear"}]`,
      AsyncResult.isSuccess(h.queries.status) &&
        h.queries.status.value.lastFailure !== undefined &&
        `[failure:${h.queries.status.value.lastFailure.error._tag}@${h.queries.status.value.lastFailure.seq}]`,
      model.showQueries && boardPanel(h, { props }),
      model.showQueries && countPanel(h, {}),
      model.showWriter && writer(h, {}),
    ),
});

const add = HtmlLocator.role("button", { name: "Add" });

const append = (state: Items["Service"], id: string, txid = id) =>
  state
    .at(params)
    .append(
      DurableState.changes(address, [
        DurableState.upsert("item", { id, board: props.board }, { headers: { txid } }),
      ]),
    );

const options = { streams, queries: [Board, Counts], linger: 50 } as const;

const mount = (transport?: "refuse" | "retry" | "offline" | "unknown") =>
  Effect.gen(function* () {
    const send = yield* Deferred.make<void>();
    const disconnect = yield* Deferred.make<void>();
    let available = true;
    let attempts = 0;
    let received = 0;

    let services:
      | {
          engine: Sync.Engine["Service"];
          state: Items["Service"];
          host: Option.Option<Sync.MemoryHost["Service"]>;
        }
      | undefined;

    const record = Layer.effectDiscard(
      Effect.gen(function* () {
        const state = yield* Items;
        const engine = yield* Sync.Engine;
        yield* state.at(params).create();
        yield* append(state, "confirmed");
        // Only the memory layer provides MemoryHost, so `Sync.settled` runs on it alone.
        const host = yield* Effect.serviceOption(Sync.MemoryHost);
        services = { engine, state, host };
      }).pipe(Effect.orDie),
    );

    const mutation = Create.toLayer((args, { txid }) =>
      Effect.gen(function* () {
        attempts++;
        yield* Deferred.await(send);

        if (transport === "refuse") return yield* new Refusal({ message: "Refused by server" });

        if ((transport === "retry" && attempts === 1) || transport === "unknown")
          return yield* disconnected;
        const state = yield* Items;
        received++;

        return Frontier.token(address, yield* append(state, args.id, txid));
      }),
    );

    const wire = Layer.effect(
      Items,
      Effect.map(Items, (state) => ({
        ...state,
        wire: {
          ...state.wire,
          readNext: (id, request) =>
            Effect.gen(function* () {
              // Gate the first long poll until the test can observe an outage.
              yield* Deferred.await(disconnect);

              return yield* available
                ? state.wire.readNext(id, request)
                : Effect.fail(disconnected);
            }),
        },
      })),
    ).pipe(Layer.provide(MemoryStorage.layer(streams)));

    // An unknown outcome gives up after the first attempt.
    const memoryOptions =
      transport === "unknown"
        ? { ...options, retry: { send: { schedule: Schedule.recurs(0) } } }
        : options;

    const layer =
      transport === "offline"
        ? Live.layer({ ...options, retry: { follow: Schedule.spaced(50) } }).pipe(
            Layer.provideMerge(wire),
          )
        : Live.layerMemory(memoryOptions);

    const app = Component.provide(
      App,
      Layer.merge(record, mutation).pipe(Layer.provideMerge(layer)),
    );

    const play = yield* HtmlPlay.make(app, {});

    if (services === undefined) return yield* Effect.die(new Error("Test App did not build"));

    const { host } = services;

    return {
      ...services,
      settled: Option.match(host, {
        onNone: () => Effect.die(new Error("Sync.settled needs Live.layerMemory")),
        onSome: (memory) => Effect.provideService(Sync.settled, Sync.MemoryHost, memory),
      }),
      play,
      send: Deferred.succeed(send, undefined).pipe(Effect.andThen(TestHost.settle)),
      failRead: Effect.sync(() => {
        available = false;
      }).pipe(
        Effect.andThen(Deferred.succeed(disconnect, undefined)),
        Effect.andThen(TestHost.settle),
      ),
      resumeReads: Effect.sync(() => {
        available = true;
      }),
      received: () => received,
    };
  });

const disconnected = new TransportFault({
  operation: "read",
  reason: "request",
  message: "offline",
});

const run = <A, E>(effect: Effect.Effect<A, E, TestHost.TestHost>, flush?: TestHost.Flush) =>
  effect.pipe(
    Effect.provide(Layer.merge(TestHost.layer({ flush }), TestClock.layer())),
    Effect.runPromise,
  );

test("Live.layer and Live.layerMemory name each registered query service", () => {
  expectTypeOf(Live.layerMemory(options)).toEqualTypeOf<
    Layer.Layer<Sync.Engine | Sync.MemoryHost | Live.Status | Board | Counts | Items>
  >();
  expectTypeOf(Live.layer(options)).toEqualTypeOf<
    Layer.Layer<Sync.Engine | Live.Status | Board | Counts, never, Items>
  >();
});

test("Live.layer takes no sweep option", () => {
  // @ts-expect-error The stream queries follow their entries, so there is nothing to sweep.
  Live.layer({ ...options, sweep: 25 });
});

/** Polls a cache read until it matches, on the real clock. */
const until = <A, E, R>(read: Effect.Effect<A, E, R>, matches: (value: A) => boolean) =>
  read.pipe(Effect.repeat({ schedule: Schedule.spaced(5), until: matches }), Effect.timeout(2000));

test("a lost replica fails Live.Query with its typed error and the next ask opens a new entry", () =>
  Effect.gen(function* () {
    const kill = yield* Deferred.make<void>();
    let killed = false;

    // The first long poll fails with StreamGone once released. Later followers read as usual.
    const wire = Layer.effect(
      Items,
      Effect.map(Items, (state) => ({
        ...state,
        wire: {
          ...state.wire,
          readNext: (id, request) =>
            killed
              ? state.wire.readNext(id, request)
              : Effect.andThen(
                  Deferred.await(kill),
                  Effect.suspend(() => {
                    killed = true;

                    return Effect.fail(new StreamGone({ id }));
                  }),
                ),
        },
      })),
    ).pipe(Layer.provide(MemoryStorage.layer(streams)));

    const layer = Layer.merge(
      Live.layer({ streams, queries: [Board, Counts] }).pipe(Layer.provideMerge(wire)),
      Query.layer(),
    );

    yield* Effect.gen(function* () {
      const state = yield* Items;
      yield* state.at(params).create();
      yield* append(state, "confirmed");
      const engine = yield* Sync.Engine;

      yield* Board.changes(props).pipe(Stream.runDrain, Effect.forkScoped);

      expect((yield* Board.get(props)).rows).toEqual([{ id: "confirmed", board: props.board }]);
      yield* Deferred.succeed(kill, undefined);

      const lost = yield* until(Board.peek(props), AsyncResult.isFailure);

      const failure = AsyncResult.isFailure(lost)
        ? Option.getOrUndefined(Cause.findErrorOption(lost.cause))
        : undefined;

      expect(failure).toBeInstanceOf(SyncStreamFault);
      expect(failure).toMatchObject({
        stream: address.id,
        reason: new StreamGone({ id: address.id }),
      });
      expect(failure?.message).toBe(
        `Stream ${address.id} stopped: Stream ${address.id} was deleted`,
      );

      // The query's error compares by reference, and the status record holds the same fault.
      const { lastFailure } = yield* engine.status;
      expect(lastFailure).toMatchObject({ error: { _tag: "SyncStreamFault" }, query: undefined });
      expect(lastFailure?.error.message).toBe(failure?.message);

      // The failure closed the stream and released its entry. The next ask opens a new one.
      expect((yield* Board.get(props)).rows).toEqual([{ id: "confirmed", board: props.board }]);
      yield* append(state, "after-loss");

      const fresh = yield* until(
        Board.peek(props),
        (result) => AsyncResult.isSuccess(result) && result.value.rows.length === 2,
      );

      expect(
        AsyncResult.isSuccess(fresh) &&
          Array.sort(
            Array.map(fresh.value.rows, ({ id }) => id),
            Order.String,
          ),
      ).toEqual(["after-loss", "confirmed"]);
      expect((yield* engine.status).online).toBe(true);
    }).pipe(Effect.provide(layer));
  }).pipe(Effect.scoped, Effect.runPromise));

test("a warm Live.Query emits its current result once, then one element per commit", () =>
  Effect.gen(function* () {
    const state = yield* Items;
    yield* state.at(params).create();
    yield* append(state, "confirmed");
    const board = yield* Board;
    const warm: Array<Sync.Result<unknown>> = [];
    const elements: Array<Sync.Result<unknown>> = [];

    const collect = (into: Array<Sync.Result<unknown>>) =>
      board(props).pipe(
        Stream.runForEach((result) => Effect.sync(() => void into.push(result))),
        Effect.forkScoped,
      );

    const settle = Effect.gen(function* () {
      yield* Sync.settled;

      for (let i = 0; i < 20; i++) yield* Effect.yieldNow;
    });

    // The first stream keeps the engine entry warm.
    yield* collect(warm);
    yield* settle;
    expect(warm).toHaveLength(1);

    yield* collect(elements);
    yield* settle;
    expect(elements).toHaveLength(1);
    expect(elements[0]).toBe(warm[0]);

    yield* append(state, "next");
    yield* settle;
    expect(elements).toHaveLength(2);
    expect(elements[1]?.rows).toHaveLength(2);
  }).pipe(
    Effect.provide(Layer.merge(Live.layerMemory({ streams, queries: [Board] }), Query.layer())),
    Effect.scoped,
    Effect.runPromise,
  ));

test("Story can resolve a Live mutation and Scene can supply decoded rows", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const story = yield* Story.make(writer, {});
      story.send(WriterMessage.Add()).expectHas(Create).resolve(Create, undefined);
      expect(story.model.message).toBe("Confirmed");

      const scene = yield* HtmlScene.make(boardPanel, props);
      scene
        .loaded("board", {
          rows: [{ id: "from-scene", board: props.board }],
          pending: false,
          offsets: { [address.id]: Offset.make("offset") },
        })
        .expect(Locator.text("{from-scene}", { exact: false }))
        .toExist();
    }),
  ).pipe(Effect.runPromise));

test("Play renders the optimistic row without flicker and releases the entry after linger", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount();
        expect(app.play.root.text()).toContain("{confirmed}");
        expect(
          Array.filter(app.play.root.fetches(), ({ query }) => query === Board.key),
        ).toHaveLength(1);
        const start = app.play.root.frames().length;

        yield* app.play.click(add);
        expect(app.play.root.text()).toContain("{optimistic}");
        expect(app.play.root.text()).toContain("[online:sending]");
        yield* app.send;
        yield* app.settled;

        const frames = app.play.root.frames().slice(start);

        const first = Option.getOrThrow(
          Array.findFirstIndex(frames, (frame) => frame.includes("{optimistic}")),
        );

        expect(Array.every(frames.slice(first), (frame) => frame.includes("{optimistic}"))).toBe(
          true,
        );
        expect(app.play.root.text()).toContain("Confirmed");
        expect(app.play.root.text()).toContain("[online:clear]");

        app.play.root.send(AppMessage.HideQueries());
        yield* TestHost.settle;
        yield* TestClock.adjust(25);
        expect(app.play.root.entry(Board, props)).toBeUndefined();
        expect((yield* app.engine.status).streams).toHaveLength(1);
        // One linger (50) after the cache releases the entry, the entry and its replica close.
        yield* TestClock.adjust(49);
        expect((yield* app.engine.status).streams).toHaveLength(1);
        yield* TestClock.adjust(1);
        expect((yield* app.engine.status).streams).toEqual([]);
      }),
    ),
  ));

test("Play reverts a refused write and reports its typed error", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount("refuse");
        yield* app.play.click(add);
        expect(app.play.root.text()).toContain("{optimistic}");
        yield* app.send;
        expect(app.play.root.text()).toContain("Refused by server");
        expect(app.play.root.text()).not.toContain("{optimistic}");
      }),
    ),
  ));

test("Play reverts a write with an unknown outcome and Live.Status shows its record", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount("unknown");
        yield* app.play.click(add);
        expect(app.play.root.text()).toContain("{optimistic}");
        yield* app.send;
        expect(app.play.root.text()).toMatch(
          /LiveTest\/Create \(txid [^)]+\) is unknown after 1 attempt/,
        );
        expect(app.play.root.text()).not.toContain("{optimistic}");

        const { lastFailure } = yield* app.engine.status;
        expect(lastFailure?.error).toBeInstanceOf(MutationOutcomeUnknown);
        expect(app.play.root.text()).toContain(
          `[failure:MutationOutcomeUnknown@${lastFailure?.seq}]`,
        );
      }),
    ),
  ));

test("Play confirms the write when its Command owner unmounts", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount();
        yield* app.play.click(add);
        app.play.root.send(AppMessage.HideWriter());
        yield* TestHost.settle;
        yield* app.send;
        yield* app.settled;
        expect(app.received()).toBe(1);
        expect(app.play.root.text()).toContain("{optimistic}");
        expect(app.play.root.text()).toContain("[online:clear]");
      }),
    ),
  ));

test("Live.Status shows an unknown send and its recovery", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount("retry");
        yield* app.play.click(add);
        yield* app.send;
        expect(app.play.root.text()).toContain("[online:unknown]");
        yield* TestClock.adjust(100);
        expect(app.play.root.text()).toContain("[online:clear]");
        expect(app.received()).toBe(1);
      }),
    ),
  ));

test("Live.Status goes offline and back while retaining the board", () =>
  run(
    Effect.scoped(
      Effect.gen(function* () {
        const app = yield* mount("offline");
        yield* app.failRead;
        expect(app.play.root.text()).toContain("[offline:clear]");
        expect(app.play.root.text()).toContain("{confirmed}");
        yield* app.resumeReads;
        yield* append(app.state, "after-outage");
        yield* TestClock.adjust(50);
        expect(app.play.root.text()).toContain("[online:clear]");
        expect(app.play.root.text()).toContain("{after-outage}");
      }),
    ),
  ));

for (const flush of ["queued", "first", "last"] as const) {
  test(`no tear between two queries under ${flush} flushes`, () =>
    run(
      Effect.scoped(
        Effect.gen(function* () {
          const app = yield* mount();
          const start = app.play.root.frames().length;

          for (let k = 1; k <= 20; k++) {
            yield* append(app.state, `writer-${k}`);
            yield* TestHost.settle;
            yield* app.settled;
            expect(app.play.root.text()).toContain(`{writer-${k}}`);
          }

          yield* app.play.click(add);
          yield* app.send;
          yield* app.settled;
          const frames = app.play.root.frames().slice(start);
          let commitTears = 0;
          let valueTears = 0;

          for (const frame of frames) {
            const board = /\[board@([^\]]+)\]((?:\{[^}]+\})*)/.exec(frame);
            const count = /\[counts@([^\]]+)\](\d+)/.exec(frame);

            if (board === null || count === null) continue;

            if (board[1] !== count[1]) commitTears++;

            if (Array.fromIterable(board[2]!.matchAll(/\{/g)).length !== Number(count[2]))
              valueTears++;
          }

          expect(app.play.root.text()).toMatch(/\[counts@[^\]]+\]22/);
          expect({ commitTears, valueTears }).toEqual({ commitTears: 0, valueTears: 0 });
          const directory = yield* Config.option(Config.String("SYNC_REPORT_DIR"));

          if (Option.isSome(directory)) {
            const report = yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Json))({
              flush,
              frames: frames.length,
              commitTears,
              valueTears,
            });

            yield* Effect.promise(() =>
              Bun.write(`${directory.value}/effect-ui-tears-${flush}.json`, report),
            );
          }
        }),
      ),
      flush,
    ));
}
