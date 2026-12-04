/* oxlint-disable effecttsgo/strict-effect-provide -- Standalone live tests provide their own storage at the test entry point. */
import { expect, it as baseIt, layer } from "@effect/vitest";
import {
  Array,
  Cause,
  Context,
  Effect,
  Exit,
  Fiber,
  Layer,
  Option,
  Record,
  Schema,
  Stream,
} from "effect";
import { Protocol } from "@streamsy/core/protocol";
import { DurableState, MemoryStorage, Offset, StreamId, Streamsy } from "../../src/index.ts";
import { Streams, StreamsReader, StreamsWriter } from "../../src/protocol/index.ts";

const FolderKey = Schema.String;

class Files extends Streamsy.json<Files>()(
  "FrontierStream/Files",
  "users/:user/folders/:folder/files",
  {
    params: { user: Schema.String, folder: FolderKey },
    schema: Schema.Struct({ path: Schema.String }),
  },
) {}

class UserFrontier extends Streamsy.frontierStream<UserFrontier>()(
  "FrontierStream/UserFrontier",
  "users/:user/wake",
  {
    params: { user: Schema.String },
  },
) {}

const streams = Streamsy.group(Files, UserFrontier);

const ann = { user: "ann", folder: "docs" };

const annId = Files.address(ann).id;

/**
 * Write wake changes through the wake service's wire, as `Projection.frontier`
 * does with its producer append. The frontier stream is created on first use.
 */
const writeWake = (
  user: string,
  changes: Array.NonEmptyReadonlyArray<DurableState.Entry<Streamsy.FrontierStreamCollections>>,
) =>
  Effect.gen(function* () {
    const wake = yield* UserFrontier;
    const address = UserFrontier.address({ user });

    const context = Context.make(StreamsReader, wake.wire).pipe(
      Context.add(StreamsWriter, wake.wire),
    );

    yield* Streams.create(address).pipe(Effect.provide(context));
    yield* Streams.append(address, DurableState.changes(address, changes)).pipe(
      Effect.provide(context),
    );
  });

const upsert = (stream: string, offset: string) =>
  DurableState.upsert("stream", { stream: StreamId.make(stream), offset: Offset.make(offset) });

layer(MemoryStorage.layer(streams))((it) => {
  it.effect("a frontier stream declaration has the normal State service", () =>
    Effect.gen(function* () {
      const wake = yield* UserFrontier;
      expect(wake.at({ user: "ann" })).toHaveProperty("append");
      expect(wake.at({ user: "ann" })).toHaveProperty("remove");
      expect(UserFrontier.collections).toBe(Streamsy.frontierStreamCollections);
      expect((yield* wake.at({ user: "ann" }).address).id).toBe(
        UserFrontier.address({ user: "ann" }).id,
      );

      const files = yield* Files;
      yield* files.at(ann).create();
      const tail = yield* files.at(ann).append([{ path: "a.txt" }]);
      yield* wake.at({ user: "ann" }).create();
      yield* wake
        .at({ user: "ann" })
        .append(DurableState.changes(UserFrontier, [upsert(annId, tail.offset)]));

      const { items } = yield* wake.at({ user: "ann" }).collect();
      const state = DurableState.materialize(DurableState.materialized(UserFrontier), items);
      expect(Record.fromEntries(state.rows.stream)).toEqual({
        [annId]: { stream: annId, offset: tail.offset },
      });
      // A source write alone writes no row: only a projection writes the wake.
      yield* files.at(ann).append([{ path: "b.txt" }]);
      expect(
        DurableState.materialize(
          DurableState.materialized(UserFrontier),
          (yield* wake.at({ user: "ann" }).collect()).items,
        ).rows.stream.get(annId),
      ).toEqual({
        stream: annId,
        offset: tail.offset,
      });
      yield* wake.at({ user: "ann" }).remove();
      expect((yield* Effect.flip(wake.at({ user: "ann" }).head()))._tag).toBe("StreamNotFound");
    }),
  );
});

layer(MemoryStorage.layer(streams))((it) => {
  it.effect(
    "the typed frontier stream API creates an empty stream; a repeated create answers Exists",
    () =>
      Effect.gen(function* () {
        const wake = yield* UserFrontier;
        const before = yield* Effect.flip(wake.at({ user: "cy" }).head());

        expect(before._tag).toBe("StreamNotFound");

        expect((yield* wake.at({ user: "cy" }).create())._tag).toBe("Created");
        expect((yield* wake.at({ user: "cy" }).create())._tag).toBe("Exists");

        const { items, offset } = yield* wake.at({ user: "cy" }).collect();
        const state = DurableState.materialize(DurableState.materialized(UserFrontier), items);
        expect(state.rows.stream.size).toBe(0);
        expect(offset).toBe((yield* wake.at({ user: "cy" }).head()).offset);

        // A projection's create on the same stream later also answers Exists.
        const created = yield* Streams.create(UserFrontier.address({ user: "cy" })).pipe(
          Effect.provideService(StreamsWriter, wake.wire),
        );

        expect(created._tag).toBe("Exists");
      }),
  );
});

layer(MemoryStorage.layer(streams))((it) => {
  it.effect("followFrontier collapses rows, skips saved cursors, and reports removals", () =>
    Effect.gen(function* () {
      const files = yield* Files;
      const a = { user: "ann", folder: "a" };
      const b = { user: "ann", folder: "b" };
      yield* files.at(a).create();
      const aTail = yield* files.at(a).append([{ path: "1" }]);
      yield* files.at(b).create();
      const bFirst = yield* files.at(b).append([{ path: "1" }]);
      const bTail = yield* files.at(b).append([{ path: "2" }]);
      yield* files.at(a).remove();
      yield* writeWake("ann", [
        upsert(Files.address(a).id, aTail.offset),
        upsert(Files.address(b).id, bFirst.offset),
        upsert(Files.address(b).id, bTail.offset),
        DurableState.remove("stream", Files.address(a).id),
      ]);

      const saved = new Map([[Files.address(b).id, bTail.offset]]);

      const [batch] = yield* Streamsy.followFrontier((yield* UserFrontier).at({ user: "ann" }), {
        cursors: saved,
      }).pipe(Stream.take(1), Stream.runCollect);

      expect(batch?.items).toEqual([
        Streamsy.FrontierItem.Removed({ stream: Files.address(a).id }),
      ]);
      expect(aTail._tag).toBe("Appended");

      const [cold] = yield* Streamsy.followFrontier((yield* UserFrontier).at({ user: "ann" }), {
        cursors: new Map(),
      }).pipe(Stream.take(1), Stream.runCollect);

      expect(cold?.items).toEqual([
        Streamsy.FrontierItem.Dirty({
          stream: Files.address(b).id,
          from: "-1",
          offset: bTail.offset,
          closed: false,
        }),
        Streamsy.FrontierItem.Removed({ stream: Files.address(a).id }),
      ]);
      expect(cold?.offset).toBe((yield* (yield* UserFrontier).at({ user: "ann" }).head()).offset);
    }),
  );
});

const protocol = MemoryStorage.layerProtocol();

layer(Protocol.bind(protocol, streams).pipe(Layer.provideMerge(protocol)))((it) => {
  it.effect("followFrontier applies reset and snapshot controls from the frontier stream", () =>
    Effect.gen(function* () {
      const files = yield* Files;
      yield* files.at(ann).create();
      const tail = yield* files.at(ann).append([{ path: "1" }]);
      const frontierAddress = UserFrontier.address({ user: "ann" });
      // A future compactor writes controls with the raw protocol writer of the host.
      const writer = yield* StreamsWriter;
      const kept = Files.address({ user: "ann", folder: "kept" }).id;
      yield* writer.create(frontierAddress.id, { contentType: frontierAddress.contentType });

      const write = (events: ReadonlyArray<unknown>) =>
        Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(events).pipe(
          Effect.flatMap((text) =>
            writer.append(frontierAddress.id, {
              data: new TextEncoder().encode(text),
              contentType: "application/json",
            }),
          ),
        );

      yield* write([
        DurableState.reset(),
        DurableState.snapshotStart(),
        {
          type: "stream",
          key: kept,
          value: { stream: kept, offset: tail.offset },
          headers: { operation: "upsert" },
        },
        DurableState.snapshotEnd(),
      ]);

      const batches = yield* Streamsy.followFrontier((yield* UserFrontier).at({ user: "ann" }), {
        cursors: new Map([[kept, tail.offset]]),
      }).pipe(Stream.take(1), Stream.runCollect);

      const items = Array.flatMap(batches, (batch) => batch.items);

      expect(items).toEqual([
        Streamsy.FrontierItem.Reset(),
        Streamsy.FrontierItem.Dirty({
          stream: kept,
          from: "-1",
          offset: tail.offset,
          closed: false,
        }),
        Streamsy.FrontierItem.Snapshot({ streams: new Set([kept]) }),
      ]);
    }),
  );
});

const offsetAt = (n: number) => Offset.make(`000000000000000${n}_0000000000000000`);

/** One raw JSON frontier row, as a client gets it in an HTTP page. */
const rawRow = (key: string, at: number, closed?: true) => ({
  type: "stream",
  key,
  value: closed
    ? { stream: key, offset: offsetAt(at), closed }
    : { stream: key, offset: offsetAt(at) },
  headers: { operation: "upsert" },
});

const decodePage = Schema.decodeUnknownEffect(Schema.Array(Streamsy.FrontierMessage));

baseIt.effect("frontierActions turns decoded wake pages into actions and carries a snapshot", () =>
  Effect.gen(function* () {
    const first = yield* decodePage([
      rawRow("a", 1),
      rawRow("b", 2),
      rawRow("a", 3),
      DurableState.snapshotStart(),
      rawRow("c", 1),
    ]);

    const saved = new Map([[StreamId.make("b"), offsetAt(2)]]);
    const one = Streamsy.frontierActions(first, { cursors: saved });

    expect(one.items).toEqual([
      Streamsy.FrontierItem.Dirty({
        stream: StreamId.make("a"),
        from: "-1",
        offset: offsetAt(3),
        closed: false,
      }),
      Streamsy.FrontierItem.Dirty({
        stream: StreamId.make("c"),
        from: "-1",
        offset: offsetAt(1),
        closed: false,
      }),
    ]);
    expect(one.snapshot).toEqual(new Set(["c"]));

    const second = yield* decodePage([rawRow("b", 2, true), DurableState.snapshotEnd()]);

    const two = Streamsy.frontierActions(second, {
      cursors: saved,
      snapshot: one.snapshot,
    });

    expect(two.items).toEqual([
      Streamsy.FrontierItem.Dirty({
        stream: StreamId.make("b"),
        from: offsetAt(2),
        offset: offsetAt(2),
        closed: true,
      }),
      Streamsy.FrontierItem.Snapshot({
        streams: new Set([StreamId.make("c"), StreamId.make("b")]),
      }),
    ]);
    expect(two.snapshot).toBeUndefined();
    // The input snapshot is not changed.
    expect(one.snapshot).toEqual(new Set(["c"]));

    // A change of another State type does not decode.
    const other = yield* Effect.flip(decodePage([{ ...rawRow("a", 1), type: "file" }]));

    expect(other._tag).toBe("SchemaError");
  }),
);

baseIt.effect("a wake declares its own params and names no sources", () =>
  Effect.sync(() => {
    expect(UserFrontier.address({ user: "ann" }).id).toBe("users/ann/wake");
    expect(UserFrontier.parse("users/bob/wake")).toEqual(Option.some({ user: "bob" }));

    expect(() =>
      Streamsy.frontierStream()("FrontierStream/Bad", "teams/:team/wake", {
        // @ts-expect-error -- `:team` needs a codec.
        params: {},
      }),
    ).toThrow();

    class Overlapping extends Streamsy.json<Overlapping>()(
      "FrontierStream/Over",
      "users/:user/:any",
      {
        params: { user: Schema.String, any: Schema.String },
        schema: Schema.String,
      },
    ) {}

    expect(() => Streamsy.group(Overlapping, UserFrontier)).toThrow(/overlap/);
  }),
);

const row = (key: string) => ({
  type: "stream" as const,
  key,
  value: { stream: StreamId.make(key), offset: Offset.make("0000000000000001_0000000000000000") },
  headers: { operation: "upsert" as const },
});

const drop = (key: string) => ({
  type: "stream" as const,
  key,
  headers: { operation: "delete" as const },
});

baseIt.effect("materialize folds upserts, deletes, reset and a snapshot over two calls", () =>
  Effect.sync(() => {
    const empty = DurableState.materialized(UserFrontier.address({ user: "ann" }));

    const one = DurableState.materialize(empty, [row("a"), row("b"), drop("a")]);
    expect([...one.rows.stream.keys()]).toEqual(["b"]);
    expect(empty.rows.stream.size).toBe(0);

    const open = DurableState.materialize(one, [DurableState.snapshotStart(), row("c")]);
    expect(open.snapshot?.size).toBe(1);
    expect([...open.rows.stream.keys()]).toEqual(["b", "c"]);

    const closed = DurableState.materialize(open, [DurableState.snapshotEnd()]);
    expect([...closed.rows.stream.keys()]).toEqual(["c"]);
    expect(closed.snapshot).toBeUndefined();

    const cleared = DurableState.materialize(closed, [DurableState.reset(), row("d")]);
    expect([...cleared.rows.stream.keys()]).toEqual(["d"]);
    expect([...closed.rows.stream.keys()]).toEqual(["c"]);
  }),
);

baseIt.live("awaitFrontier waits for the requested source and accepts equal or later offsets", () =>
  Effect.gen(function* () {
    const wake = yield* UserFrontier;
    yield* wake.at({ user: "ann" }).create();
    const target = { stream: annId, offset: offsetAt(2) };

    const waiting = yield* Streamsy.awaitFrontier(
      (yield* UserFrontier).at({ user: "ann" }),
      target,
    ).pipe(Effect.forkScoped);

    yield* writeWake("ann", [upsert("other", offsetAt(3)), upsert(annId, offsetAt(1))]);
    expect(waiting.pollUnsafe()).toBeUndefined();
    yield* writeWake("ann", [upsert(annId, offsetAt(2))]);
    yield* Fiber.join(waiting).pipe(Effect.timeout("2 seconds"));
    yield* Streamsy.awaitFrontier((yield* UserFrontier).at({ user: "ann" }), {
      ...target,
      offset: offsetAt(1),
    });

    const absent = yield* Streamsy.awaitFrontier((yield* UserFrontier).at({ user: "ann" }), {
      ...target,
      stream: StreamId.make("absent"),
    }).pipe(Effect.timeoutOption("10 millis"));

    expect(Option.isNone(absent)).toBe(true);
  }).pipe(Effect.provide(MemoryStorage.layer(streams))),
);

baseIt.live("awaitFrontier respects a reset on a later history page", () =>
  Effect.gen(function* () {
    yield* writeWake("ann", [upsert(annId, offsetAt(3))]);
    yield* writeWake("ann", [DurableState.reset(), upsert("other", offsetAt(3))]);

    const absent = yield* Streamsy.awaitFrontier((yield* UserFrontier).at({ user: "ann" }), {
      stream: annId,
      offset: offsetAt(3),
    }).pipe(Effect.timeoutOption("10 millis"));

    expect(Option.isNone(absent)).toBe(true);
    yield* writeWake("ann", [upsert(annId, offsetAt(3))]);
    yield* Streamsy.awaitFrontier((yield* UserFrontier).at({ user: "ann" }), {
      stream: annId,
      offset: offsetAt(3),
    });
  }).pipe(Effect.provide(MemoryStorage.layer(streams, { readLimit: 1 }))),
);

baseIt.live("awaitFrontier forwards a saved wake cursor and follow options", () =>
  Effect.gen(function* () {
    const wake = yield* UserFrontier;
    yield* wake.at({ user: "ann" }).create();
    const saved = (yield* wake.at({ user: "ann" }).collect()).offset;
    const options = { from: saved, live: "long-poll" as const };
    const annWake = wake.at({ user: "ann" });
    let observed: Parameters<typeof annWake.follow>[0];

    const waiting = yield* Streamsy.awaitFrontier(
      {
        ...annWake,
        follow: (follow) => {
          observed = follow;

          return annWake.follow(follow);
        },
      },
      { stream: annId, offset: offsetAt(2) },
      options,
    ).pipe(Effect.forkScoped);

    yield* writeWake("ann", [upsert(annId, offsetAt(2))]);
    yield* Fiber.join(waiting).pipe(Effect.timeout("2 seconds"));
    expect(observed).toMatchObject({ offset: saved, live: "long-poll" });
    expect(observed).not.toHaveProperty("from");
  }).pipe(Effect.provide(MemoryStorage.layer(streams))),
);

class Reflected extends Streamsy.state<Reflected>()(
  "FrontierStream/Reflected",
  "users/:user/reflected",
  {
    params: { user: Schema.String },
    collections: {
      row: { schema: Schema.Struct({ id: Schema.String }), key: "id" },
      position: Streamsy.frontier,
    },
  },
) {}

baseIt.live("awaitFrontier waits on the frontier collection of any State class", () =>
  Effect.gen(function* () {
    const reflected = yield* Reflected;
    const params = { user: "ann" };
    const lsn = "00000000016B6C50";
    yield* reflected.at(params).create();

    const waiting = yield* Streamsy.awaitFrontier((yield* Reflected).at(params), {
      stream: "slot",
      offset: lsn,
    }).pipe(Effect.forkScoped);

    // A data row keyed like the source is not a frontier row.
    yield* reflected
      .at(params)
      .append(DurableState.changes(Reflected, [DurableState.upsert("row", { id: "slot" })]));
    expect(waiting.pollUnsafe()).toBeUndefined();
    yield* reflected
      .at(params)
      .append(
        DurableState.changes(Reflected, [
          DurableState.upsert("position", { stream: "slot", offset: lsn }),
        ]),
      );
    yield* Fiber.join(waiting).pipe(Effect.timeout("2 seconds"));
  }).pipe(Effect.provide(MemoryStorage.layer(Streamsy.group(Reflected)))),
);

class Plain extends Streamsy.state<Plain>()("FrontierStream/Plain", "plain", {
  collections: { row: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

baseIt.effect("awaitFrontier dies on a State class without one frontier collection", () =>
  Effect.gen(function* () {
    const exit = yield* Effect.exit(
      Streamsy.awaitFrontier((yield* Plain).singleton, { stream: "slot", offset: "1" }),
    );

    expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toEqual(
      new RangeError("awaitFrontier requires a State class with one Streamsy.frontier collection"),
    );
  }).pipe(Effect.provide(MemoryStorage.layer(Streamsy.group(Plain)))),
);

baseIt.effect("frontierActions gives no Dirty for a row whose offset is not an Offset", () =>
  Effect.gen(function* () {
    const page = yield* decodePage([
      { ...rawRow("a", 1), value: { stream: "a", offset: "", closed: true } },
      { ...rawRow("b", 1), value: { stream: "b", offset: "-1" } },
      rawRow("c", 1),
    ]);

    expect(Streamsy.frontierActions(page, { cursors: new Map() }).items).toEqual([
      Streamsy.FrontierItem.Dirty({
        stream: StreamId.make("c"),
        from: "-1",
        offset: offsetAt(1),
        closed: false,
      }),
    ]);
  }),
);
