import { expect, layer } from "@effect/vitest";
import { Array, Effect, Layer, Schema } from "effect";
import { DurableState, MemoryStorage, StreamAddress, Streamsy } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Commit,
  Projection,
  StateTable,
  StateTableBackend,
  Transaction,
} from "@streamsy/projection";
import * as Family from "./support/families.ts";

const row = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

class Progress extends Streamsy.frontierStream<Progress>()(
  "FrontierOption/Progress",
  "option/progress",
  {
    params: {},
  },
) {}

class Rows extends Streamsy.state<Rows>()("FrontierOption/Rows", "option/rows", {
  params: {},
  collections: { row },
}) {}

class Table extends Streamsy.state<Table>()("FrontierOption/Table", "option/table", {
  params: {},
  collections: { row, reflected: Streamsy.frontier },
}) {}

const upsert = (id: string) => DurableState.upsert("row", { id });

const frontierRow = (type: string, value: Streamsy.Frontier) => ({
  type,
  key: value.stream,
  value,
  headers: { operation: "upsert" },
});

/** The frontier rows of collection `type`, in write order. */
const values = (
  items: ReadonlyArray<StreamAddress.StateEvent<unknown>>,
  type: string,
): ReadonlyArray<unknown> =>
  Array.flatMap(items, (item) =>
    StreamAddress.isUpsert(item) && item.type === type ? [item.value] : [],
  );

const host = Family.withFamilies(
  Layer.mergeAll(CheckpointStore.layer, Transaction.layer, StateTableBackend.layerMemory).pipe(
    Layer.provideMerge(MemoryStorage.layerProtocol()),
  ),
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
        params: {},
        inputs: { input },
        outputs: { rows: Rows, progress: Progress },
        commit: Commit.producer,
        frontier: true,
        emit: ({ item }) => ({ rows: [upsert(item)] }),
      }).at({});

      yield* Streams.create(input);
      yield* (yield* Rows).create({});
      yield* (yield* Progress).create({});
      const tail = yield* Streams.append(input, ["a"]);
      yield* Projection.run(projection);

      expect((yield* (yield* Progress).collect({})).items).toEqual([
        frontierRow("stream", { stream: input.id, offset: tail.offset }),
      ]);
      expect((yield* (yield* Rows).collect({})).items).toEqual(
        DurableState.changes(Rows.at({}), {}, [upsert("a")]),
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
          collections: { row, progress: Streamsy.frontier },
        });

        const projection = Projection.emit({
          id: "option-closed",
          params: {},
          inputs: { a, b },
          outputs: { output },
          commit: Commit.producer,
          frontier: true,
          emit: () => ({}),
        }).at({});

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
          collections: { row, progress: Streamsy.frontier },
        });

        const common = {
          id: `option-gone-${form}`,
          params: {},
          inputs: { a, b },
          outputs: { output },
          commit: Commit.producer,
          emit: () => ({}),
        } as const;

        const projection = (
          form === "collection"
            ? Projection.emit({ ...common, frontier: true })
            : Projection.emit({ ...common, frontier: Progress })
        ).at({});

        const read =
          form === "collection" ? Streams.collect(output) : Streams.collect(Progress.at({}));

        yield* Streams.create(a);
        yield* Streams.create(b);
        yield* Streams.create(output);
        yield* (yield* Progress).create({});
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
        params: {},
        inputs: { table: Table },
        outputs: {},
        commit: Commit.producer,
        frontier: Progress,
        emit: () => ({}),
      }).at({});

      const table = yield* Table;
      yield* table.create({});
      yield* (yield* Progress).create({});

      const tail = yield* table.append(
        {},
        DurableState.changes(Table.at({}), {}, [
          upsert("a"),
          DurableState.upsert("reflected", upstream),
        ]),
      );

      yield* Projection.run(projection);

      expect((yield* (yield* Progress).collect({})).items).toEqual([
        frontierRow("stream", upstream),
        frontierRow("stream", { stream: Table.at({}).id, offset: tail.offset }),
      ]);
    }),
  );

  it.effect("a StateTable frontier stream forwards the frontier rows of its State stream", () =>
    Effect.gen(function* () {
      const upstream = { stream: "postgres", offset: "00000000000000F2" };
      const bound = StateTable.define(Table, { frontier: Progress }).at({});
      const table = yield* Table;
      const progress = yield* Progress;
      const before = (yield* progress.collect({})).items.length;

      const tail = yield* table.append(
        {},
        DurableState.changes(Table.at({}), {}, [DurableState.upsert("reflected", upstream)]),
      );

      yield* Projection.run(bound);

      expect((yield* progress.collect({})).items.slice(before)).toEqual([
        frontierRow("stream", upstream),
        frontierRow("stream", { stream: Table.at({}).id, offset: tail.offset }),
      ]);
      yield* Streamsy.awaitFrontier(Progress, {}, upstream);
    }),
  );
});
