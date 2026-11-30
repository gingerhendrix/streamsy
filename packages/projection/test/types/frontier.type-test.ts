import { Effect, Schema } from "effect";
import { DurableState, Streamsy } from "@streamsy/core";
import { Commit, Projection } from "@streamsy/projection";

class Source extends Streamsy.json<Source>()("FrontierTypes/Source", "source", {
  params: {},
  schema: Schema.String,
}) {}

class Rows extends Streamsy.state<Rows>()("FrontierTypes/Rows", "rows", {
  params: {},
  collections: {
    row: { schema: Schema.Struct({ id: Schema.String }), key: "id" },
    progress: Streamsy.frontier,
  },
}) {}

const options = {
  id: "frontier-types",
  params: {},
  inputs: { source: Source },
  outputs: { rows: Rows },
  commit: Commit.producer,
  frontier: true,
} as const;

const state = { schema: Schema.Finite, initial: 0 };

const rows = (id: string) => ({ rows: [DurableState.upsert("row", { id })] });

const emit = Projection.emit({ ...options, emit: ({ item }) => rows(item) });

Projection.mapAccum({
  ...options,
  state,
  mapAccum: (count, { item }) => [count + 1, rows(item)],
});

Projection.mapAccumBatch({
  ...options,
  state,
  mapAccumBatch: (count, batch) => [count + batch.source.items.length, {}],
});

const run = Projection.run(emit.at({}));

type Assert<T extends true> = T;

export type OutputServiceRequired = Assert<Rows extends Effect.Services<typeof run> ? true : false>;

Projection.emit({
  ...options,
  // @ts-expect-error frontier is opt-in with the literal true.
  frontier: false,
  emit: () => ({}),
});

Projection.fold({
  id: "frontier-fold",
  params: {},
  inputs: { source: Source },
  state,
  commit: Commit.transaction,
  // @ts-expect-error frontier: true needs output batches, so fold takes only a frontier stream.
  frontier: true,
  fold: (count) => count + 1,
});

Projection.process({
  id: "frontier-process",
  params: {},
  inputs: { source: Source },
  commit: Commit.transaction,
  // @ts-expect-error frontier: true needs output batches, so process takes only a frontier stream.
  frontier: true,
  process: () => Effect.void,
});
