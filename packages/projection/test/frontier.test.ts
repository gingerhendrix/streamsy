import { expect, layer, it as test } from "@effect/vitest";
import { Array, Effect, Layer, Match, Schema } from "effect";
import { DurableState, MemoryStorage, Streamsy } from "@streamsy/core";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Commit,
  Projection,
  type ProjectionFault,
  Transaction,
} from "@streamsy/projection";
import * as Family from "./support/families.ts";

const row = { schema: Schema.Struct({ id: Schema.String }), key: "id" } as const;

const reflected = { row, progress: Streamsy.frontier };

class Output extends Streamsy.state<Output>()("Frontier/Output", "frontier/output/:id", {
  params: { id: Schema.String },
  collections: reflected,
}) {}

class Routed extends Streamsy.state<Routed>()("Frontier/Routed", "frontier/routed/:key/:gen", {
  params: { key: Schema.String, gen: Schema.FiniteFromString },
  collections: reflected,
}) {}

const input = Family.json("frontier/input", { schema: Schema.String });

const common = {
  params: {},
  inputs: { input },
  frontier: true,
  commit: Commit.transaction,
} as const;

const state = { schema: Schema.Finite, initial: 0 };

const upsert = (id: string) => DurableState.upsert("row", { id });

const progress = (offset: string) => ({
  type: "progress",
  key: input.id,
  value: { stream: input.id, offset },
  headers: { operation: "upsert" },
});

const host = Family.withFamilies(
  Layer.mergeAll(CheckpointStore.layer, Transaction.layer).pipe(
    Layer.provideMerge(MemoryStorage.layerProtocol()),
  ),
  Output,
);

for (const kind of ["emit", "mapAccum", "mapAccumBatch"] as const) {
  layer(host)((it) => {
    it.effect(`${kind} appends the frontier last and combines two source appends in one unit`, () =>
      Effect.gen(function* () {
        const id = `frontier-${kind}`;
        const output = Family.state(id, { collections: reflected });
        const other = Family.state(`${id}-other`, { collections: { row } });

        const second = Family.state(`${id}-second`, {
          collections: { position: Streamsy.frontier },
        });

        const definition = { ...common, id, outputs: { output, other, second } };
        const produced = (item: string) => ({ output: [upsert(item)], other: [upsert(item)] });

        const run: Effect.Effect<
          { readonly units: number; readonly items: number },
          ProjectionFault,
          CheckpointStore | Transaction | Streamsy.Wildcard
        > = Match.value(kind).pipe(
          Match.when("emit", () =>
            Projection.run(
              Projection.emit({ ...definition, emit: ({ item }) => produced(item) }).at({}),
            ),
          ),
          Match.when("mapAccum", () =>
            Projection.run(
              Projection.mapAccum({
                ...definition,
                state,
                mapAccum: (count, { item }) => [count + 1, produced(item)],
              }).at({}),
            ),
          ),
          Match.when("mapAccumBatch", () =>
            Projection.run(
              Projection.mapAccumBatch({
                ...definition,
                state,
                mapAccumBatch: (count, batch) => {
                  const rows = Array.map(batch.input.items, upsert);

                  return [count + rows.length, { output: rows, other: rows }];
                },
              }).at({}),
            ),
          ),
          Match.exhaustive,
        );

        yield* Streams.create(input);
        yield* Streams.create(output);
        yield* Streams.create(other);
        yield* Streams.create(second);
        yield* Streams.append(input, ["a"]);
        const last = yield* Streams.append(input, ["b"]);
        const appends: string[] = [];
        const writer = yield* StreamsWriter;

        const result = yield* run.pipe(
          Family.provideWriter({
            ...writer,
            append: (stream, request) => {
              if (stream === output.id) appends.push(new TextDecoder().decode(request.data));

              return writer.append(stream, request);
            },
          }),
        );

        const rows = DurableState.changes(output, {}, [upsert("a"), upsert("b")]);
        const items = [...rows, progress(last.offset)];

        expect(result).toMatchObject({ units: 1, items: 2 });
        const decode = Schema.decodeEffect(Schema.fromJsonString(Schema.Unknown));

        expect(yield* Effect.forEach(appends, (append) => decode(append))).toEqual([items]);
        expect((yield* Streams.collect(output)).items).toEqual(items);
        expect((yield* Streams.collect(other)).items).toEqual(rows);
        expect((yield* Streams.collect(second)).items).toEqual([
          { ...progress(last.offset), type: "position" },
        ]);
      }),
    );
  });
}

layer(host)((it) => {
  it.effect("a producer unit with no handler rows still publishes a frontier", () =>
    Effect.gen(function* () {
      const params = { id: "no-rows" };
      const output = yield* Output;

      const projection = Projection.emit({
        ...common,
        id: "frontier-no-rows",
        params: { id: Schema.String },
        outputs: { output: Output },
        commit: Commit.producer,
        emit: () => ({}),
      }).at(params);

      yield* Streams.create(input);
      yield* output.create(params);
      const append = yield* Streams.append(input, ["no change"]);
      yield* Projection.run(projection);
      expect((yield* output.collect(params)).items).toEqual([progress(append.offset)]);
    }),
  );

  it.effect("a manual frontier remains an ordinary handler row when the option is omitted", () =>
    Effect.gen(function* () {
      const manualInput = Family.json("frontier/manual-input", { schema: Schema.String });
      const output = Family.state("frontier/manual", { collections: reflected });
      const value = { stream: "another-source", offset: "0000000000000003" };
      const entry = DurableState.upsert("progress", value);

      const projection = Projection.emit({
        id: "manual-frontier",
        params: {},
        inputs: { input: manualInput },
        outputs: { output },
        commit: Commit.transaction,
        emit: () => ({ output: [entry] }),
      }).at({});

      yield* Streams.create(manualInput);
      yield* Streams.create(output);
      yield* Streams.append(manualInput, ["a"]);
      yield* Projection.run(projection);
      expect((yield* Streams.collect(output)).items).toEqual(
        DurableState.changes(output, {}, [entry]),
      );
    }),
  );
});

test("frontier requires a fixed State output with the frontier schema and key", () => {
  const lookalike = Family.state("frontier/lookalike", {
    collections: {
      wrongSchema: {
        schema: Schema.Struct({ stream: Schema.String, offset: Schema.String }),
        key: "stream",
      },
      wrongKey: { schema: Streamsy.Frontier, key: "offset" },
    },
  });

  expect(() =>
    Projection.emit({
      ...common,
      id: "missing-frontier",
      outputs: { lookalike },
      emit: () => ({}),
    }),
  ).toThrow(new RangeError("frontier requires a fixed State output with a frontier collection"));
});

test("frontier rejects more than one frontier collection on an output", () => {
  const ambiguous = Family.state("frontier/ambiguous", {
    collections: { first: Streamsy.frontier, second: Streamsy.frontier },
  });

  expect(() =>
    Projection.emit({
      ...common,
      id: "ambiguous-frontier",
      outputs: { ambiguous },
      emit: () => ({}),
    }),
  ).toThrow(new RangeError("frontier output ambiguous declares more than one frontier collection"));
});

test("frontier rejects a Commit that does not write outputs", () => {
  expect(() =>
    Projection.emit({
      ...common,
      id: "unsupported-commit",
      outputs: { output: Output.at({ id: "unsupported" }) },
      // @ts-expect-error A checkpoint Commit cannot publish output batches.
      commit: Commit.checkpoint,
      emit: () => ({}),
    }),
  ).toThrow(new RangeError("frontier requires Commit.transaction or Commit.producer"));
});

test("frontier rejects routed outputs at build", () => {
  expect(() =>
    // @ts-expect-error Projection.process cannot set frontier: true.
    Projection.process({
      ...common,
      id: "routed-frontier",
      outputs: { output: Projection.perGeneration(Routed, "gen", { routeBy: ["key"] }) },
      process: () => Effect.void,
    }),
  ).toThrow(new RangeError("frontier does not support routed outputs"));
});
