/* oxlint-disable typescript/no-explicit-any, typescript/no-unnecessary-type-parameters -- IsAny detects an erased type, and Same compares two types with a phantom parameter. */
/**
 * `Projection.Bound` (projections 0.18 plan, section 5).
 *
 * 1. Every constructor's binding is assignable to `Bound` (`View.circuit` is checked in views).
 * 2. A declaration is not.
 * 3. A helper generic over `B extends Bound` keeps the binding's types through the runners.
 */
import { Effect, Schema } from "effect";

import { Streamsy } from "@streamsy/core";

import { Projection } from "../src/index.ts";

import type { Bound } from "../src/bound.ts";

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

const viaHelper = runLogged(total.singleton);

const processed = runLogged(logged.singleton);

const emitted = runLogged(doubled.singleton);

type IsAny<T> = 0 extends 1 & T ? true : false;

type Same<A, B> =
  IsAny<A> extends true
    ? false
    : IsAny<B> extends true
      ? false
      : (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
        ? true
        : false;

type Assert<T extends true> = T;

// Finding 3: the helper's result is the direct call's result.
export type KeepsTypes = [
  Assert<Same<typeof viaHelper, typeof direct>>,
  Assert<Same<Effect.Success<typeof viaHelper>["state"], number>>,
  Assert<Same<keyof Effect.Success<typeof viaHelper>["offsets"], "numbers">>,
  Assert<Same<typeof processed, ReturnType<typeof Projection.run<typeof logged.singleton>>>>,
  Assert<Same<Effect.Success<typeof processed>["state"], undefined>>,
  Assert<Same<typeof emitted, ReturnType<typeof Projection.run<typeof doubled.singleton>>>>,
];
