import { Effect, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { Commit, Projection, type AttachOptions, type FrontierStream } from "@streamsy/projection";

class Source extends Streamsy.json<Source>()("AcceptedTypes/Source", "source", {
  params: {},
  schema: Schema.Finite,
}) {}

class Accepted extends Streamsy.frontierStream<Accepted>()(
  "FrontierStreamTypes/Accepted",
  "accepted/:id",
  {
    params: { id: Schema.String },
  },
) {}

const bound = Projection.fold({
  id: "types",
  params: { id: Schema.String },
  inputs: { source: Source },
  frontier: Accepted,
  commit: Commit.transaction,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (state, entry) => state + entry.item,
}).at({ id: "one" });

// The kernel's output service is required even though handlers do not use it.
export const run = Projection.run(bound);

type Assert<T extends true> = T;

export type OutputServiceRequired = Assert<
  Accepted extends Effect.Services<typeof run> ? true : false
>;

Projection.process({
  id: "wrong-type",
  params: { id: Schema.FiniteFromString },
  inputs: {},
  commit: Commit.transaction,
  // @ts-expect-error frontier stream params retain their decoded type
  frontier: Accepted,
  process: () => Effect.void,
});

Projection.process({
  id: "wrong-class",
  params: {},
  inputs: {},
  commit: Commit.transaction,
  // @ts-expect-error a frontier stream requires frontier stream collections
  frontier: Source,
  process: () => Effect.void,
});

// @ts-expect-error a frontier stream requires an explicit supported commit strategy
Projection.fold({
  id: "missing-commit",
  params: { id: Schema.String },
  inputs: { source: Source },
  frontier: Accepted,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (state) => state,
});

Projection.fold({
  id: "wrong-commit",
  params: { id: Schema.String },
  inputs: { source: Source },
  frontier: Accepted,
  // @ts-expect-error checkpoint does not publish frontier rows
  commit: Commit.checkpoint,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (state) => state,
});

class FixedFrontier extends Streamsy.frontierStream<FixedFrontier>()(
  "AcceptedTypes/FixedFrontier",
  "fixed-wake",
  {
    params: {},
  },
) {}

export const fixedFrontier: FrontierStream<{}> = FixedFrontier;

export const parameterizedFrontier: FrontierStream<{ readonly id: string }> = Accepted;

export const triggers: AttachOptions = { triggers: [fixedFrontier] };

export const invalidTriggers: AttachOptions = {
  // @ts-expect-error triggers must resolve without params
  triggers: [Accepted],
};

// @ts-expect-error JSON declarations are not frontier streams
export const invalidFrontier: FrontierStream = Source;
