import { Protocol } from "@streamsy/core/protocol";
import { Layer, Effect, Schema, Stream } from "effect";
import {
  Streamsy,
  Frontier,
  StreamAddress,
  MemoryStorage,
  type InputOffset,
  type StorageOwner,
} from "@streamsy/core";
import { type StreamsReader, type StreamsWriter } from "@streamsy/core/protocol";
import {
  CheckpointStore,
  Projection,
  StateTable,
  type ProjectionFault,
} from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("ProjectionTypes/Input", "types/input/:id", {
  params: { id: Schema.String },
  schema: Schema.Finite,
}) {}

class Other extends Streamsy.json<Other>()("ProjectionTypes/Other", "types/other/:id", {
  params: { id: Schema.String },
  schema: Schema.String,
}) {}

class Result extends Streamsy.json<Result>()("ProjectionTypes/Result", "types/result/:id", {
  schema: Schema.Finite,
  params: { id: Schema.String },
}) {}

const legacyParams = { id: Schema.String };

class Wake extends Streamsy.state<Wake>()("ProjectionTypes/Frontier", "types/wake/:id", {
  params: legacyParams,
  collections: Frontier.collections,
}) {}

const legacyBase = { id: "legacy", params: legacyParams, inputs: { input: Input } };

const legacyState = { schema: Schema.Finite, initial: 0 };

const legacyOutput = { outputs: { result: Result } };

Projection.fold({
  ...legacyBase,
  state: legacyState,
  fold: (sum) => sum,
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

Projection.process({
  ...legacyBase,
  transaction: true,
  process: () => Effect.void,
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

Projection.emit({
  ...legacyBase,
  ...legacyOutput,
  emit: () => ({ result: [] }),
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

Projection.mapAccum({
  ...legacyBase,
  ...legacyOutput,
  state: legacyState,
  mapAccum: (sum) => [sum, { result: [] }],
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

Projection.mapAccumBatch({
  ...legacyBase,
  ...legacyOutput,
  state: legacyState,
  mapAccumBatch: (sum) => [sum, { result: [] }],
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

Projection.frontier({
  id: legacyBase.id,
  params: legacyBase.params,
  input: Input,
  output: Wake,
  // @ts-expect-error version is no longer a projection option
  version: 3,
});

// @ts-expect-error version is not a StateTable option
StateTable.define(Wake, { version: 3 });

const transactional = Projection.process({
  transaction: true,
  id: "types/transactional",
  inputs: { input: Input.address({ id: "a" }) },
  process: () => Effect.void,
}).singleton;

const declared = Projection.emit({
  id: "types/named",
  params: { id: Schema.String },
  inputs: { input: Input, other: Other },
  outputs: { result: Result },
  emit: (entry) => Effect.succeed({ result: entry.input === "input" ? [entry.item] : [] }),
});

const named = declared.at({ id: "a" });

const processRun = Projection.run(transactional);

const namedRun = Projection.run(named);

const namedFollow = Projection.follow(named);

const Totals = Schema.Struct({ sum: Schema.Finite, words: Schema.Array(Schema.String) });

const folded = Projection.fold({
  id: "types/folded",
  params: { id: Schema.String },
  inputs: { input: Input, other: Other },
  state: { schema: Totals, initial: { sum: 0, words: [] } },
  fold: (totals, entry) =>
    entry.input === "input"
      ? { ...totals, sum: totals.sum + entry.item }
      : { ...totals, words: [...totals.words, entry.item] },
});

const foldedRead = Projection.saved(folded.at({ id: "a" }));

const foldedRun = Projection.run(folded.at({ id: "a" }));

const foldedFollow = Projection.follow(folded.at({ id: "a" }));

const statefulOutputs = Projection.mapAccumBatch({
  id: "types/stateful-outputs",
  params: { id: Schema.String },
  inputs: { input: Input },
  outputs: { result: Result },
  state: { schema: Schema.Finite, initial: ({ id }) => id.length },
  mapAccumBatch: (count, batch) =>
    Effect.succeed([count + batch.input.items.length, { result: batch.input.items }] as const),
});

const statefulRun = Projection.run(statefulOutputs.at({ id: "a" }));

const statefulRead = Projection.saved(statefulOutputs.at({ id: "a" }));

const statelessRead = Projection.saved(named);

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

type SuccessOf<T> = T extends Effect.Effect<infer A, any, any> ? A : never;

type ElementOf<T> = T extends Stream.Stream<infer A, any, any> ? A : never;

type StreamServices<T> = T extends Stream.Stream<any, any, infer R> ? R : never;

export type Checks = [
  Assert<Same<Effect.Services<typeof statefulRun>, Input | Result | CheckpointStore>>,
  Assert<Same<SuccessOf<typeof foldedRead>["state"], typeof Totals.Type>>,
  Assert<Same<keyof SuccessOf<typeof foldedRead>["offsets"], "input" | "other">>,
  Assert<Same<SuccessOf<typeof foldedRead>["offsets"]["other"], InputOffset>>,
  Assert<Same<SuccessOf<typeof statefulRead>["state"], number>>,
  Assert<Same<keyof SuccessOf<typeof statefulRead>["offsets"], "input">>,
  Assert<Same<SuccessOf<typeof statelessRead>["state"], undefined>>,
  Assert<Same<keyof SuccessOf<typeof statelessRead>["offsets"], "input" | "other">>,
  Assert<Same<keyof SuccessOf<typeof namedRun>["offsets"], "input" | "other">>,
  Assert<Same<SuccessOf<typeof namedRun>["state"], undefined>>,
  Assert<Same<SuccessOf<typeof foldedRun>["state"], typeof Totals.Type>>,
  Assert<
    Same<SuccessOf<typeof foldedRun>["status"], "caught-up" | "limit-reached" | "source-closed">
  >,
  Assert<Same<ElementOf<typeof foldedFollow>["state"], typeof Totals.Type>>,
  Assert<Same<keyof ElementOf<typeof foldedFollow>["offsets"], "input" | "other">>,
  Assert<Same<ElementOf<typeof namedFollow>["state"], undefined>>,
  Assert<Same<Effect.Services<typeof foldedRead>, CheckpointStore>>,
  Assert<Same<Extract<keyof typeof statefulOutputs, "state">, never>>,
  Assert<Same<Effect.Services<typeof processRun>, Input | StorageOwner>>,
  Assert<Same<Effect.Services<typeof namedRun>, Input | Other | Result | CheckpointStore>>,
  Assert<Same<StreamServices<typeof namedFollow>, Input | Other | Result | CheckpointStore>>,
  Assert<Same<Extract<Effect.Services<typeof namedRun>, StreamsReader | StreamsWriter>, never>>,
];

const missing = Effect.gen(function* () {
  return yield* namedRun.pipe(
    Effect.provideContext(
      yield* Layer.build(
        Protocol.bind(MemoryStorage.layerProtocol(), Streamsy.group(Input, Other)),
      ),
    ),
  );
});

// oxlint-disable effecttsgo/missing-effect-context -- This negative test deliberately omits Result.
// @ts-expect-error the declared output stream must be provided.
export const incomplete: Effect.Effect<unknown, ProjectionFault, StorageOwner> = missing;

// oxlint-enable effecttsgo/missing-effect-context
export const bareRef = Projection.process({
  transaction: true,
  id: "bare",
  // @ts-expect-error plain refs do not carry a stream key
  inputs: { input: StreamAddress.json("plain", { schema: Schema.Finite }) },
  process: () => Effect.void,
}).singleton;

// Widening loses the exact keys, but must not erase the unresolved requirement.
// oxlint-disable effecttsgo/any-unknown-in-error-context, effecttsgo/missing-effect-context -- These negative tests deliberately widen declarations.
const widenedInputs: import("@streamsy/projection").InputMap = {
  input: Input.address({ id: "a" }),
};

const widened = Projection.run(
  Projection.process({
    transaction: true,
    id: "widened",
    inputs: widenedInputs,
    process: () => Effect.void,
  }).singleton,
);

const widenedOutput: Streamsy.Address<number, unknown> = Result.address({ id: "a" });

const widenedNamed = Projection.run(
  Projection.emit({
    id: "widened-output",
    inputs: { input: Input.address({ id: "a" }) },
    outputs: { result: widenedOutput },
    emit: () => Effect.succeed({ result: [1] }),
  }).singleton,
);

export type WidenedChecks = [
  Assert<Same<Effect.Services<typeof widened>, unknown>>,
  Assert<Same<Effect.Services<typeof widenedNamed>, unknown>>,
];

// @ts-expect-error a widened input map retains an unsatisfied requirement
export const cannotRunWidened: Effect.Effect<unknown, ProjectionFault> = widened;

// @ts-expect-error a widened output declaration retains an unsatisfied requirement
export const cannotRunWidenedOutput: Effect.Effect<unknown, ProjectionFault> = widenedNamed;
// oxlint-enable effecttsgo/any-unknown-in-error-context, effecttsgo/missing-effect-context

export const singleInput = Projection.process({
  transaction: true,
  id: "single-input-removed",
  // @ts-expect-error A projection requires an inputs map.
  input: Input.address({ id: "a" }),
  process: () => Effect.void,
}).singleton;

export const singleOutputsInput = Projection.emit({
  id: "single-outputs-input-removed",
  // @ts-expect-error An outputs projection also requires an inputs map.
  input: Input.address({ id: "a" }),
  outputs: { output: Other.address({ id: "a" }) },
  emit: () => Effect.succeed({ output: [] }),
}).singleton;

// A projection without params can omit them, and its bound value is `singleton`.
export const withoutParams = Projection.process({
  transaction: true,
  id: "no-params",
  inputs: { input: Input.address({ id: "a" }) },
  process: () => Effect.void,
}).singleton;

// @ts-expect-error at requires the declared params.
declared.at({});

// @ts-expect-error at checks the decoded param types.
declared.at({ id: 1 });

// oxlint-disable effecttsgo/any-unknown-in-error-context, effecttsgo/floating-effect -- This negative test deliberately passes an unbound declaration.
// @ts-expect-error runners take the bound value, not the declaration.
Projection.run(declared);
// oxlint-enable effecttsgo/any-unknown-in-error-context, effecttsgo/floating-effect

Projection.fold({
  id: "fold-without-state",
  inputs: { input: Input.address({ id: "a" }) },
  // @ts-expect-error fold needs a state: field
  fold: () => 0,
});

Projection.fold({
  id: "state-without-fold",
  inputs: { input: Input.address({ id: "a" }) },
  // @ts-expect-error fold takes fold, not process
  state: { schema: Schema.Finite, initial: 0 },
  process: () => Effect.void,
});

Projection.fold({
  id: "fold-returns-wrong-state",
  inputs: { input: Input.address({ id: "a" }) },
  state: { schema: Schema.Finite, initial: 0 },
  // @ts-expect-error the step returns the declared state type
  fold: () => "wrong",
});

Projection.emit({
  id: "state-arg-without-state",
  inputs: { input: Input.address({ id: "a" }) },
  outputs: {},
  // @ts-expect-error without state: the handler gets no state argument
  emit: (_state: number, _batch: string) => Effect.succeed({}),
});

// @ts-expect-error a stateless declaration has no state source
export const statelessState = declared.state;

const retireSingleton = Projection.process({
  transaction: true,
  id: "types/retire-singleton",
  inputs: { input: Input.address({ id: "a" }) },
  process: () => Effect.void,
});

const retireWithParams = Projection.process({
  transaction: true,
  id: "types/retire-params",
  params: { id: Schema.String },
  inputs: { input: Input },
  process: () => Effect.void,
});

void Projection.retire(retireSingleton, { generation: 1 });

void Projection.retire(retireSingleton, { generation: 1, streams: "close" });

// @ts-expect-error a declaration without params takes no params argument
void Projection.retire(retireSingleton, {}, { generation: 1 });

void Projection.retire(retireWithParams, { id: "a" }, { generation: 1 });

// @ts-expect-error a declaration with params requires them
void Projection.retire(retireWithParams, { generation: 1 });

Projection.fold({
  ...legacyBase,
  state: legacyState,
  fold: (sum) => sum,
  // @ts-expect-error onOffsetGone names the inputs of the projection
  onOffsetGone: { other: "restart" },
});

Projection.fold({
  ...legacyBase,
  state: legacyState,
  fold: (sum) => sum,
  // @ts-expect-error onOffsetGone takes "fail" or "restart"
  onOffsetGone: { input: "skip" },
});

Projection.fold({
  ...legacyBase,
  state: legacyState,
  fold: (sum) => sum,
  onOffsetGone: { input: "restart" },
});
