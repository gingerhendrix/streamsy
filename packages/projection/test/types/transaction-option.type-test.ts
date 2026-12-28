/**
 * The `transaction` and `cleanup` options of the constructors: inference, requirements and
 * the type errors for each misuse. Plan 0.18 P-B, from its probe.
 */
import { Context, Effect, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Streamsy, type StorageOwner } from "@streamsy/core";
import { type CheckpointStore, Projection, type ProjectionFault } from "@streamsy/projection";

const { fold, emit, mapAccumBatch, process } = Projection;

class Input extends Streamsy.json<Input>()("probe/Input", "probe/input/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Result extends Streamsy.json<Result>()("probe/Result", "probe/result/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Rows extends Streamsy.json<Rows>()("probe/Rows", "probe/rows/:id/:generation", {
  params: { id: Schema.String, generation: Schema.FiniteFromString },
  schema: Schema.Finite,
}) {}

class Failed extends Schema.TaggedError<Failed, { readonly brand: unique symbol }>()(
  "probe/Failed",
  {},
) {}

class Audit extends Context.Service<Audit, {}>()("probe/Audit") {}

const params = { id: Schema.String };

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

type SuccessOf<T> = T extends Effect.Effect<infer A, any, any> ? A : never;

type ErrorOf<T> = T extends Effect.Effect<any, infer E, any> ? E : never;

// 1. Inference of C, I, O, E and R, on both write paths.

const folded = fold({
  id: "probe/fold",
  params,
  inputs: { input: Input },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum, { item }, unit) => Effect.as(Audit, sum + item + unit.params.id.length),
});

const foldedInTransaction = fold({
  id: "probe/fold-tx",
  params,
  inputs: { input: Input },
  transaction: true,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum, { item }) => (item < 0 ? Effect.fail(new Failed()) : Effect.succeed(sum + item)),
});

const emitted = emit({
  id: "probe/emit",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  emit: ({ item }) => ({ result: [item * 3] }),
});

const emittedInTransaction = emit({
  id: "probe/emit-tx",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  transaction: true,
  emit: ({ item }) => ({ result: [item * 3] }),
});

const accumulated = mapAccumBatch({
  id: "probe/map-accum-batch",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  state: { schema: Schema.Finite, initial: 0 },
  mapAccumBatch: (count, batch) => [count + batch.input.items.length, { result: [count] }] as const,
});

const processed = process({
  id: "probe/process",
  params,
  inputs: { input: Input },
  process: Projection.each(({ item }) => (item < 0 ? Effect.fail(new Failed()) : Audit)),
});

const processedInTransaction = process({
  id: "probe/process-tx",
  params,
  inputs: { input: Input },
  transaction: true,
  prepare: (batch) => Effect.succeed(batch.input.items.length),
  cleanup: () => Effect.asVoid(Audit),
  process: (_batch, _unit, { prepared }) =>
    Effect.flatMap(SqlClient.SqlClient, (sql) => sql.unsafe(`SELECT ${prepared}`)),
});

const routed = process({
  id: "probe/process-routed",
  params,
  generation: 1,
  inputs: { input: Input },
  outputs: { rows: Projection.perGeneration(Rows, "generation") },
  transaction: true,
  prepare: (_batch, _unit, { outputs }) => Effect.succeed(outputs.rows.id),
  process: (_batch, _unit, { prepared, outputs }) => {
    const id: string = prepared;
    const rows: ReturnType<typeof Rows.address> = outputs.rows;

    return Effect.asVoid(Effect.succeed([id, rows]));
  },
});

const foldedRun = Projection.run(folded.at({ id: "a" }));

const foldedTxRun = Projection.run(foldedInTransaction.at({ id: "a" }));

const emittedRun = Projection.run(emitted.at({ id: "a" }));

const emittedTxRun = Projection.run(emittedInTransaction.at({ id: "a" }));

const accumulatedRun = Projection.run(accumulated.at({ id: "a" }));

const processedRun = Projection.run(processed.at({ id: "a" }));

const processedTxRun = Projection.run(processedInTransaction.at({ id: "a" }));

const routedRun = Projection.run(routed.at({ id: "a" }));

export type InferenceChecks = [
  Assert<Same<SuccessOf<typeof foldedRun>["state"], number>>,
  Assert<Same<keyof SuccessOf<typeof foldedRun>["offsets"], "input">>,
  Assert<Same<Parameters<typeof folded.at>[0], { readonly id: string }>>,
  Assert<Same<ErrorOf<typeof foldedTxRun>, Failed | ProjectionFault>>,
  Assert<Same<ErrorOf<typeof processedRun>, Failed | ProjectionFault>>,
  Assert<Same<SuccessOf<typeof accumulatedRun>["state"], number>>,
  Assert<Same<SuccessOf<typeof emittedRun>["state"], undefined>>,
  Assert<Same<keyof ReturnType<typeof routed.at>["streams"], string>>,
];

// 3. `transaction: true` puts StorageOwner in R. Its absence puts CheckpointStore there.

export type RequirementChecks = [
  Assert<Same<Effect.Services<typeof foldedRun>, Input | Audit | CheckpointStore>>,
  Assert<Same<Effect.Services<typeof foldedTxRun>, Input | StorageOwner>>,
  Assert<Same<Effect.Services<typeof emittedRun>, Input | Result | CheckpointStore>>,
  Assert<
    Same<
      Effect.Services<typeof emittedTxRun>,
      Input | Result | StorageOwner | Streamsy.Owned<Result>
    >
  >,
  Assert<Same<Effect.Services<typeof accumulatedRun>, Input | Result | CheckpointStore>>,
  Assert<Same<Effect.Services<typeof processedRun>, Input | Audit | CheckpointStore>>,
  Assert<
    Same<Effect.Services<typeof processedTxRun>, Input | Audit | SqlClient.SqlClient | StorageOwner>
  >,
  Assert<
    Same<Effect.Services<typeof routedRun>, Input | Rows | StorageOwner | Streamsy.Owned<Rows>>
  >,
];

// 2. Each misuse is a type error.

// @ts-expect-error prepare requires transaction: true
process({
  id: "probe/prepare-without-transaction",
  inputs: { input: Input.address({ id: "a" }) },
  prepare: () => Effect.void,
  process: () => Effect.void,
});

// @ts-expect-error cleanup requires transaction: true
process({
  id: "probe/cleanup-without-transaction",
  inputs: { input: Input.address({ id: "a" }) },
  cleanup: () => Effect.void,
  process: () => Effect.void,
});

// @ts-expect-error outputs require transaction: true
process({
  id: "probe/outputs-without-transaction",
  params,
  generation: 1,
  inputs: { input: Input },
  outputs: { rows: Projection.perGeneration(Rows, "generation") },
  process: () => Effect.void,
});

process({
  id: "probe/process-false",
  inputs: { input: Input.address({ id: "a" }) },
  // @ts-expect-error transaction accepts only true
  transaction: false,
  process: () => Effect.void,
});

fold({
  id: "probe/fold-false",
  inputs: { input: Input.address({ id: "a" }) },
  // @ts-expect-error transaction accepts only true
  transaction: false,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum) => sum,
});

emit({
  id: "probe/emit-false",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  // @ts-expect-error transaction accepts only true
  transaction: false,
  emit: () => ({}),
});

declare const computed: boolean;

emit({
  id: "probe/emit-computed",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  // @ts-expect-error a computed boolean does not choose the write path
  transaction: computed,
  emit: () => ({}),
});

fold({
  id: "probe/fold-cleanup",
  inputs: { input: Input.address({ id: "a" }) },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum) => sum,
  // @ts-expect-error cleanup requires transaction: true
  cleanup: () => Effect.void,
});

emit({
  id: "probe/emit-cleanup",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  emit: () => ({}),
  // @ts-expect-error cleanup requires transaction: true
  cleanup: () => Effect.void,
});

const cleanedEmit = emit({
  id: "probe/emit-cleanup-tx",
  params,
  inputs: { input: Input },
  outputs: { result: Result },
  transaction: true,
  cleanup: () => Effect.asVoid(Audit),
  emit: ({ item }) => ({ result: [item] }),
});

const cleanedFold = fold({
  id: "probe/fold-cleanup-tx",
  inputs: { input: Input.address({ id: "a" }) },
  transaction: true,
  cleanup: () => Effect.asVoid(Audit),
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum) => sum,
});

const cleanedEmitRun = Projection.run(cleanedEmit.at({ id: "a" }));

const cleanedFoldRun = Projection.run(cleanedFold.singleton);

export type CleanupChecks = [
  Assert<
    Same<
      Effect.Services<typeof cleanedEmitRun>,
      Input | Result | Audit | StorageOwner | Streamsy.Owned<Result>
    >
  >,
  Assert<Same<Effect.Services<typeof cleanedFoldRun>, Input | Audit | StorageOwner>>,
];
