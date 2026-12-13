import { expect, layer } from "@effect/vitest";
import { Array, Effect, Layer, Schema } from "effect";
import { DurableState, MemoryStorage, Streamsy, Frontier } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { CheckpointStore, Projection, StateTable } from "@streamsy/projection";
import * as Family from "./support/families.ts";

const row = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

class Progress extends Frontier.stream<Progress>()("FrontierOption/Progress", "option/progress") {}

class Rows extends Streamsy.state<Rows>()("FrontierOption/Rows", "option/rows", {
  collections: { row },
}) {}

class Table extends Streamsy.state<Table>()("FrontierOption/Table", "option/table", {
  collections: { row, reflected: Frontier.collection },
}) {}

const upsert = (id: string) => DurableState.upsert("row", { id });

const frontierRow = (type: string, value: Frontier.Row) => ({
  type,
  key: value.stream,
  value,
  headers: { operation: "upsert" },
});

/** The frontier rows of collection `type`, in write order. */
const values = (
  items: ReadonlyArray<DurableState.Event<unknown>>,
  type: string,
): ReadonlyArray<unknown> =>
  Array.flatMap(items, (item) =>
    DurableState.isUpsert(item) && item.type === type ? [item.value] : [],
  );

const host = Family.withFamilies(
  CheckpointStore.layer.pipe(Layer.provideMerge(MemoryStorage.layerProtocol())),
  Progress,
  Rows,
  Table,
);

layer(host)((it) => {
  it.effect("a frontier stream is an ordinary output under frontier: true", () =>
    Effect.gen(function* () {
      const input = Family.json("option/outputs-input", { schema: Schema.String });

      const projection = Projection.emit({
        id: "option-outputs",
        inputs: { input },
        outputs: { rows: Rows, progress: Progress },
        frontier: true,
        emit: ({ item }) => ({ rows: [upsert(item)] }),
      }).singleton;

      yield* Streams.create(input);
      yield* (yield* Rows).singleton.create();
      yield* (yield* Progress).singleton.create();
      const tail = yield* Streams.append(input, ["a"]);
      yield* Projection.run(projection);

      expect((yield* (yield* Progress).singleton.collect()).items).toEqual([
        frontierRow("stream", { stream: input.id, offset: tail.offset }),
      ]);
      expect((yield* (yield* Rows).singleton.collect()).items).toEqual(
        DurableState.changes(Rows, [upsert("a")]),
      );
    }),
  );
});

layer(host)((it) => {
  it.effect(
    "frontier: true writes closed once, at the close, even when the offset did not move",
    () =>
      Effect.gen(function* () {
        const a = Family.json("option/closed-a", { schema: Schema.String });
        const b = Family.json("option/closed-b", { schema: Schema.String });

        const output = Family.state("option/closed-output", {
          collections: { row, progress: Frontier.collection },
        });

        const projection = Projection.emit({
          id: "option-closed",
          inputs: { a, b },
          outputs: { output },
          frontier: true,
          emit: () => ({}),
        }).singleton;

        yield* Streams.create(a);
        yield* Streams.create(b);
        yield* Streams.create(output);
        const tail = yield* Streams.append(a, ["x"]);
        yield* Projection.run(projection);
        const closed = yield* Streams.append(a, [], { close: true });
        yield* Projection.run(projection);
        const later = yield* Streams.append(b, ["y"]);
        yield* Projection.run(projection);

        expect(closed.offset).toBe(tail.offset);
        expect(values((yield* Streams.collect(output)).items, "progress")).toEqual([
          { stream: a.id, offset: tail.offset },
          { stream: a.id, offset: tail.offset, closed: true },
          { stream: b.id, offset: later.offset },
        ]);
      }),
  );
});

for (const form of ["collection", "stream"] as const) {
  layer(host)((it) => {
    it.effect(`a gone input publishes no row in the ${form} form`, () =>
      Effect.gen(function* () {
        const a = Family.json(`option/gone-${form}-a`, { schema: Schema.String });
        const b = Family.json(`option/gone-${form}-b`, { schema: Schema.String });

        const output = Family.state(`option/gone-${form}-output`, {
          collections: { row, progress: Frontier.collection },
        });

        const common = {
          id: `option-gone-${form}`,
          params: {},
          inputs: { a, b },
          outputs: { output },
          emit: () => ({}),
        } as const;

        const projection = (
          form === "collection"
            ? Projection.emit({ ...common, frontier: true })
            : Projection.emit({ ...common, frontier: Progress })
        ).singleton;

        const read =
          form === "collection" ? Streams.collect(output) : Streams.collect(Progress.address());

        yield* Streams.create(a);
        yield* Streams.create(b);
        yield* Streams.create(output);
        yield* (yield* Progress).singleton.create();
        yield* Streams.append(a, ["x"]);
        yield* Projection.run(projection);
        const before = values((yield* read).items, form === "collection" ? "progress" : "stream");
        yield* Streams.remove(a);
        const tail = yield* Streams.append(b, ["y"]);
        yield* Projection.run(projection);
        const after = values((yield* read).items, form === "collection" ? "progress" : "stream");

        expect(before).toEqual([expect.objectContaining({ stream: a.id })]);
        expect(after.slice(before.length)).toEqual([{ stream: b.id, offset: tail.offset }]);
      }),
    );
  });
}

layer(host)((it) => {
  it.effect("a frontier stream forwards the frontier rows of a State input", () =>
    Effect.gen(function* () {
      const upstream = { stream: "postgres", offset: "00000000000000F1" };

      const projection = Projection.emit({
        id: "option-forward",
        inputs: { table: Table },
        outputs: {},
        frontier: Progress,
        emit: () => ({}),
      }).singleton;

      const table = (yield* Table).singleton;
      yield* table.create();
      yield* (yield* Progress).singleton.create();

      const tail = yield* table.append(
        DurableState.changes(Table, [upsert("a"), DurableState.upsert("reflected", upstream)]),
      );

      yield* Projection.run(projection);

      expect((yield* (yield* Progress).singleton.collect()).items).toEqual([
        frontierRow("stream", upstream),
        frontierRow("stream", { stream: Table.address().id, offset: tail.offset }),
      ]);
    }),
  );

  it.effect("a StateTable frontier stream forwards the frontier rows of its State stream", () =>
    Effect.gen(function* () {
      const upstream = { stream: "postgres", offset: "00000000000000F2" };
      const bound = StateTable.define(Table, { frontier: Progress }).singleton;
      const table = (yield* Table).singleton;
      const progress = (yield* Progress).singleton;
      const before = (yield* progress.collect()).items.length;

      const tail = yield* table.append(
        DurableState.changes(Table, [DurableState.upsert("reflected", upstream)]),
      );

      yield* Projection.run(bound);

      expect((yield* progress.collect()).items.slice(before)).toEqual([
        frontierRow("stream", upstream),
        frontierRow("stream", { stream: Table.address().id, offset: tail.offset }),
      ]);
      yield* Frontier.await((yield* Progress).singleton, upstream);
    }),
  );
});

layer(host)((it) => {
  // RB-1: `Projection.forget` deletes the checkpoint and keeps the frontier stream. The rebuild
  // starts again at producer seq 0 under the same producer id and epoch, and reads the history in
  // fewer units than the first run. The frontier stream already holds the earlier sequences and
  // answers Duplicate. The producer path moves past them, so later units still write rows.
  it.effect("after Projection.forget, later appends get frontier rows (RB-1)", () =>
    Effect.gen(function* () {
      const input = Family.json("option/forget-input", { schema: Schema.String });

      const projection = Projection.emit({
        id: "option-forget",
        inputs: { input },
        outputs: {},
        frontier: Progress,
        emit: () => ({}),
      }).singleton;

      const progress = (yield* Progress).singleton;
      yield* progress.create();
      yield* Streams.create(input);

      /** Append one item and run one unit over it. */
      const step = (item: string) =>
        Streams.append(input, [item]).pipe(Effect.tap(() => Projection.run(projection)));

      // Three units: producer seqs 0, 1 and 2.
      const a = yield* step("a");
      const b = yield* step("b");
      const c = yield* step("c");

      yield* Projection.forget(projection);
      // The rebuild reads a, b and c in one unit.
      yield* Projection.run(projection);

      const d = yield* step("d");
      const e = yield* step("e");

      expect(values((yield* progress.collect()).items, "stream")).toEqual(
        Array.map([a, b, c, c, d, e], ({ offset }) => ({ stream: input.id, offset })),
      );
      yield* Frontier.await(progress, { stream: input.id, offset: e.offset });
    }),
  );
});

/** One message to a read, so a replay takes one unit for each message. */
const paged = Family.withFamilies(
  CheckpointStore.layer.pipe(Layer.provideMerge(MemoryStorage.layerProtocol({ readLimit: 1 }))),
  Progress,
);

layer(paged)((it) => {
  // FR-1: records today's behaviour for a decision. A new generation replays from the start
  // under a new producer epoch, so its first row lands after the old generation's higher row.
  it.effect("a rebuild into the same frontier stream writes a row at a lower offset (FR-1)", () =>
    Effect.gen(function* () {
      const input = Family.json("option/rebuild-input", { schema: Schema.String });

      const projection = (generation: number) =>
        Projection.emit({
          id: "option-rebuild",
          generation,
          inputs: { input },
          outputs: {},
          frontier: Progress,
          emit: () => ({}),
        }).singleton;

      const progress = (yield* Progress).singleton;
      yield* progress.create();
      yield* Streams.create(input);
      const first = yield* Streams.append(input, ["a"]);
      const second = yield* Streams.append(input, ["b"]);
      yield* Projection.run(projection(1));
      yield* Projection.run(projection(2), { limit: 1 });

      expect(values((yield* progress.collect()).items, "stream")).toEqual([
        { stream: input.id, offset: first.offset },
        { stream: input.id, offset: second.offset },
        { stream: input.id, offset: first.offset },
      ]);
    }),
  );
});
