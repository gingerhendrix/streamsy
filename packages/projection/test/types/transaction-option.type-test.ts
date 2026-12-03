/* oxlint-disable typescript/no-explicit-any -- The probe declares constructor signatures only. */
/**
 * Plan 0.18 P-B probe: the `transaction: true` constructor signatures, declared beside the
 * 0.17 constructors so the existing fixtures keep compiling. The real constructors replace
 * these declarations in the next commits.
 */
import { Context, Effect, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Streamsy, type StorageOwner } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Entry, Slices } from "../../src/batch.ts";
import type { CheckpointStore, ProjectionKey } from "../../src/checkpoint-store.ts";
import type { Emitted, Folded } from "../../src/commit.ts";
import type {
  Addresses,
  Common,
  Declaration,
  FrontierResult,
  FrontierServices,
  Inputs,
  OutputBound,
  OutputDeclaration,
  OutputsWithin,
  RunningDeclaration,
  StatefulDeclaration,
  AccumulatingDeclaration,
} from "../../src/declaration.ts";
import type { ProjectionFault } from "../../src/fault.ts";
import type { FrontierOutput } from "../../src/frontier.ts";
import { Projection } from "../../src/index.ts";
import type { RoutedMap, StaticOutputMap } from "../../src/outputs.ts";
import type { OutputsContext, ProcessContext } from "../../src/process.ts";
import type { StateDefinition } from "../../src/state.ts";
import type { Emits, Step } from "../../src/step.ts";
import type { Unit } from "../../src/unit.ts";
import type { WakeAt } from "../../src/wake-at.ts";

/** `transaction: true` needs the storage owner; the default path needs a checkpoint store. */
type WriteRequirements<T, CR = never> = [T] extends [true] ? StorageOwner | CR : CheckpointStore;

interface Transaction<T> {
  /** Land the unit in the storage owner's transaction. */
  readonly transaction?: T;
}

type TimerResult<A> = 0 extends 1 & A
  ? void
  : [Extract<A, WakeAt>] extends [never]
    ? void
    : void | WakeAt;

declare function fold<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  A = never,
  SI = never,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Common<C, I, W, HE, HR> &
    Transaction<T> & {
      readonly state: StateDefinition<A, SI, StreamRoute.Params<NoInfer<C>>>;
      readonly fold: (
        state: NoInfer<A>,
        entry: Entry<Addresses<I>>,
        unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      ) => Step<A, E, R>;
    },
): StatefulDeclaration<
  C,
  I,
  A,
  E,
  R,
  FrontierResult<Folded<A>, W>,
  never,
  WriteRequirements<T>,
  FrontierServices<W>,
  HE,
  HR
>;

declare function emit<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Common<C, I, W, HE, HR> &
    Transaction<T> & {
      readonly outputs: O & OutputsWithin<C, O>;
      readonly emit: ((
        entry: Entry<Addresses<I>>,
        unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      ) => Step<X, E, R>) &
        (Exclude<keyof X, keyof O> extends never
          ? unknown
          : { readonly undeclaredOutput: Exclude<keyof X, keyof O> });
    },
): OutputDeclaration<
  C,
  I,
  O,
  E,
  R,
  Emitted<O>,
  never,
  WriteRequirements<T>,
  never,
  FrontierServices<W>,
  HE,
  HR
>;

declare function mapAccumBatch<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  A = never,
  SI = never,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Common<C, I, W, HE, HR> &
    Transaction<T> & {
      readonly outputs: O & OutputsWithin<C, O>;
      readonly state: StateDefinition<A, SI, StreamRoute.Params<NoInfer<C>>>;
      readonly mapAccumBatch: ((
        state: NoInfer<A>,
        batch: Slices<Addresses<I>>,
        unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      ) => Step<readonly [A, X], E, R>) &
        (Exclude<keyof X, keyof O> extends never
          ? unknown
          : { readonly undeclaredOutput: Exclude<keyof X, keyof O> });
    },
): AccumulatingDeclaration<
  C,
  I,
  O,
  A,
  E,
  R,
  never,
  WriteRequirements<T>,
  FrontierServices<W>,
  HE,
  HR
>;

/** The no-transaction overload: at least once, no prepare, outputs or cleanup. */
declare function process<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  E = never,
  R = never,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
  A = void,
>(
  definition: Common<C, I, W, HE, HR> & {
    readonly transaction?: undefined;
    readonly outputs?: never;
    readonly prepare?: never;
    readonly cleanup?: never;
    readonly process: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: ProcessContext,
    ) => Effect.Effect<A, E, R>;
  },
): RunningDeclaration<
  C,
  I,
  E,
  R,
  FrontierResult<TimerResult<A>, W>,
  never,
  CheckpointStore,
  never,
  FrontierServices<W>,
  HE,
  HR
>;
/** The transaction overload: prepare, outputs and cleanup are allowed. */
declare function process<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends RoutedMap = {},
  E = never,
  R = never,
  Prepared = void,
  PE = never,
  PR = never,
  CR = never,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
  A = void,
>(
  definition: Common<C, I, W, HE, HR> & {
    readonly transaction: true;
    readonly outputs?: O & OutputsWithin<C, O>;
    readonly prepare?: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: OutputsContext<O>,
    ) => Effect.Effect<Prepared, PE, PR>;
    readonly cleanup?: (key: ProjectionKey) => Effect.Effect<void, ProjectionFault, CR>;
    readonly process: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: ProcessContext<Prepared> & OutputsContext<O>,
    ) => Effect.Effect<A, E, R>;
  },
): [keyof O] extends [never]
  ? RunningDeclaration<
      C,
      I,
      E | PE,
      R,
      FrontierResult<TimerResult<A>, W>,
      never,
      StorageOwner | CR | PR,
      never,
      FrontierServices<W>,
      HE,
      HR
    >
  : Declaration<
      C,
      OutputBound<
        I,
        O,
        E | PE,
        R,
        FrontierResult<TimerResult<A>, W>,
        never,
        StorageOwner | CR | PR,
        never,
        FrontierServices<W>
      >,
      HE,
      HR
    >;

// ---------------------------------------------------------------------------------------------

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
    const rows: ReturnType<typeof Rows.at> = outputs.rows;
    void id;
    void rows;

    return Effect.void;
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
  Assert<Same<Effect.Services<typeof emittedTxRun>, Input | Result | StorageOwner>>,
  Assert<Same<Effect.Services<typeof accumulatedRun>, Input | Result | CheckpointStore>>,
  Assert<Same<Effect.Services<typeof processedRun>, Input | Audit | CheckpointStore>>,
  Assert<
    Same<Effect.Services<typeof processedTxRun>, Input | Audit | SqlClient.SqlClient | StorageOwner>
  >,
  Assert<Same<Effect.Services<typeof routedRun>, Input | Rows | StorageOwner>>,
];

// 2. Each misuse is a type error.

// @ts-expect-error prepare requires transaction: true
process({
  id: "probe/prepare-without-transaction",
  inputs: { input: Input.at({ id: "a" }) },
  prepare: () => Effect.void,
  process: () => Effect.void,
});

// @ts-expect-error cleanup requires transaction: true
process({
  id: "probe/cleanup-without-transaction",
  inputs: { input: Input.at({ id: "a" }) },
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
  inputs: { input: Input.at({ id: "a" }) },
  // @ts-expect-error transaction accepts only true
  transaction: false,
  process: () => Effect.void,
});

fold({
  id: "probe/fold-false",
  inputs: { input: Input.at({ id: "a" }) },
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
  inputs: { input: Input.at({ id: "a" }) },
  transaction: true,
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum) => sum,
  // @ts-expect-error cleanup exists only on process
  cleanup: () => Effect.void,
});
