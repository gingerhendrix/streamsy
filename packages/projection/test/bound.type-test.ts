/* oxlint-disable typescript/no-explicit-any, effecttsgo/any-unknown-in-error-context, typescript/no-unnecessary-type-parameters -- Probe for plan P-C: it measures how the defaults of an Executable alias erase types. */
/**
 * P-C probe (projections 0.18 plan, section 5). Not a public API yet.
 *
 * Findings, as assertions:
 * 1. Every constructor's binding is assignable to `Bound` (and `View.circuit`, checked in views).
 * 2. With today's runner signatures, `Projection.run(bound)` on `B extends Bound` infers from the
 *    constraint: state and services become `any`, the error `unknown`, offsets lose their input names (`keyof` is `string`).
 * 3. A runner generic over `B`, with its result computed from `B`, keeps the binding's types.
 */
import { Effect, Schema } from "effect";

import { Streamsy } from "@streamsy/core";

import { Projection, type InputMap, type Progress } from "../src/index.ts";

import type { Executable } from "../src/executable.ts";

type Bound<
  I extends InputMap = any,
  E = unknown,
  R = unknown,
  Q = unknown,
  Result = unknown,
  S = any,
  OR = unknown,
> = Executable<I, E, R, Q, Result, S, OR>;

class Numbers extends Streamsy.json<Numbers>()("Bound/Numbers", "numbers", {
  schema: Schema.Finite,
}) {}

class Doubled extends Streamsy.json<Doubled>()("Bound/Doubled", "doubled", {
  schema: Schema.Finite,
}) {}

class Files extends Streamsy.json<Files>()("Bound/Files", "files/:folderId", {
  params: { folderId: Schema.String },
  schema: Schema.String,
}) {}

class Wake extends Streamsy.frontierStream<Wake>()("Bound/Wake", "wake") {}

const total = Projection.fold({
  id: "bound-total",
  inputs: { numbers: Numbers },
  state: { schema: Schema.Finite, initial: 0 },
  fold: (sum, { item }) => sum + item,
});

const doubled = Projection.emit({
  id: "bound-doubled",
  inputs: { numbers: Numbers },
  outputs: { doubled: Doubled },
  emit: ({ item }) => ({ doubled: [item * 2] }),
});

const logged = Projection.process({
  id: "bound-logged",
  inputs: { numbers: Numbers },
  process: () => Effect.void,
});

const routed = Projection.process({
  id: "bound-routed",
  inputs: { numbers: Numbers },
  outputs: { doubled: Doubled },
  transaction: true,
  process: () => Effect.void,
});

const running = Projection.mapAccum({
  id: "bound-running",
  inputs: { numbers: Numbers },
  outputs: { doubled: Doubled },
  state: { schema: Schema.Finite, initial: 0 },
  mapAccum: (sum, { item }) => [sum + item, { doubled: [sum + item] }] as const,
});

const batched = Projection.mapAccumBatch({
  id: "bound-batched",
  inputs: { numbers: Numbers },
  outputs: { doubled: Doubled },
  state: { schema: Schema.Finite, initial: 0 },
  mapAccumBatch: (count, batch) =>
    Effect.succeed([count + batch.numbers.items.length, { doubled: batch.numbers.items }] as const),
});

const wakes = Projection.frontier({
  id: "bound-wakes",
  params: { folderId: Schema.String },
  input: Files,
  output: Wake,
});

// Finding 1: every constructor's binding is assignable.
export const bindings: ReadonlyArray<Bound> = [
  total.singleton,
  doubled.singleton,
  logged.singleton,
  routed.singleton,
  running.singleton,
  batched.singleton,
  wakes.at({ folderId: "a" }),
];

// @ts-expect-error a declaration is not a bound projection
export const declaration: Bound = total;

const runLogged = <B extends Bound>(bound: B) => Projection.run(bound).pipe(Effect.tap(Effect.log));

const direct = Projection.run(total.singleton);

const logged1 = runLogged(total.singleton);

type IsAny<T> = 0 extends 1 & T ? true : false;

type Same<A, B> =
  IsAny<A> extends true ? false : [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

type Success<T> = T extends Effect.Effect<infer A, infer _E, infer _R> ? A : never;

// Finding 2: the alias alone does not keep the binding's types through today's `run`.
export type Probe = [
  Assert<Same<Success<typeof direct>["state"], number>>,
  Assert<IsAny<Success<typeof logged1>["state"]>>,
  Assert<IsAny<Effect.Services<typeof logged1>>>,
  Assert<unknown extends Effect.Error<typeof logged1> ? true : false>,
  // Offsets lose their input names: every key is accepted.
  Assert<"not-an-input" extends keyof Success<typeof logged1>["offsets"] ? true : false>,
];

// Finding 3: a run signature generic over B keeps them.
type InputsOf<B> = B extends Bound<infer I> ? I : never;

type StateOf<B> = B extends { readonly state: { readonly initial: () => infer S } } ? S : never;

type ErrorOf<B> = B extends Bound<any, infer E> ? E : never;

declare const runB: <B extends Bound>(
  bound: B,
) => Effect.Effect<
  Progress<[StateOf<B>] extends [never] ? undefined : StateOf<B>, InputsOf<B>>,
  ErrorOf<B>
>;

const runLoggedB = <B extends Bound>(bound: B) => runB(bound).pipe(Effect.tap(Effect.log));

const loggedB = runLoggedB(total.singleton);

const loggedP = runLoggedB(logged.singleton);

export type ProbeB = [
  Assert<Same<Success<typeof loggedB>["state"], number>>,
  Assert<Same<Success<typeof loggedB>["offsets"], Success<typeof direct>["offsets"]>>,
  Assert<Same<Success<typeof loggedP>["state"], undefined>>,
];
