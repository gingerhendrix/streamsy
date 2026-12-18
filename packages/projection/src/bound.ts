/* oxlint-disable typescript/no-explicit-any -- `any` in the defaults and in `infer` positions accepts every binding: `Executable` uses `I` and `S` in both input and output positions. */
import type { Effect } from "effect";
import type { Streamsy, Frontier } from "@streamsy/core";
import type { InputMap, InputServices, OnOffsetGone } from "./batch.ts";
import type { Identity } from "./checkpoint-store.ts";
import type { GenerationOutputBindings } from "./per-generation.ts";
import type { BoundState as StateOfBinding } from "./state.ts";
import type { Executable } from "./executable.ts";
import type { StateValue } from "./snapshot.ts";
import type { WritePath } from "./write/model.ts";

/**
 * Any bound projection: `declaration.singleton`, `declaration.at(params)`, or a binding that
 * another package builds, such as a `View.circuit` binding. A declaration is not a `Bound`:
 * bind it first.
 *
 * Use it as the constraint of a helper that takes any bound projection. The runners are
 * generic over the binding and compute their result types from it, so the helper keeps the
 * binding's state, offsets, error and services:
 *
 * ```ts
 * const runLogged = <B extends Projection.Bound>(bound: B) =>
 *   Projection.run(bound).pipe(Effect.tap(Effect.log));
 *
 * // state is number, and offsets has one key per input of `total`.
 * const progress = runLogged(total.singleton);
 * ```
 *
 * The type parameters are the binding's inputs, handler error, handler services, write path
 * services, handler result, state and output services. Their defaults accept every binding.
 * `Projection.current` takes only `fold` bindings.
 */
export type Bound<
  I extends InputMap = any,
  E = unknown,
  R = unknown,
  Q = unknown,
  Result = unknown,
  S = any,
  OR = unknown,
> = Executable<I, E, R, Q, Result, S, OR>;

/**
 * The constraint of the runners (`run`, `pass`, `follow` and `attach`). It reads like `Bound`,
 * with the handler parameters typed `never`, so a binding with generic inputs (`Bound<I>`
 * inside a generic helper) is accepted too.
 *
 * A compiler error that says an argument "is not assignable to parameter of type `Runnable`"
 * usually means a declaration was passed to a runner. A declaration has no `writePath` or
 * `process`: pass `declaration.singleton` or `declaration.at(params)` instead. Write
 * `Projection.Bound` as the constraint of your own helpers.
 */
export interface Runnable extends Identity, GenerationOutputBindings {
  readonly inputs: InputMap;
  /** By input name. An input without an entry fails. */
  readonly onOffsetGone?: Readonly<Record<string, OnOffsetGone | undefined>> | undefined;
  readonly state?: StateOfBinding<any> | undefined;
  readonly streams?: Readonly<Record<string, Streamsy.Address<unknown, unknown>>>;
  readonly accepted?: Streamsy.Address<Frontier.Event, unknown>;
  readonly writePath: WritePath<unknown>;
  readonly prepare?: (...args: never) => Effect.Effect<unknown, unknown, unknown>;
  readonly process: (...args: never) => Effect.Effect<unknown, unknown, unknown>;
}

/** Internal: the inputs of a binding. */
export type BoundInputs<B> = B extends { readonly inputs: infer I extends InputMap } ? I : never;

/** Internal: the declared state type, or `never` without `state:`. */
export type BoundStateType<B> = B extends { readonly state?: infer D }
  ? D extends { readonly initial: () => infer S }
    ? S
    : never
  : never;

/** Internal: the state value a runner returns, `undefined` without `state:`. */
export type BoundStateValue<B> = StateValue<BoundStateType<B>>;

type ProcessError<B> = B extends {
  readonly process: (...args: any) => Effect.Effect<any, infer E, any>;
}
  ? E
  : never;

type PrepareError<B> = B extends { readonly prepare?: infer P }
  ? P extends (...args: any) => Effect.Effect<any, infer E, any>
    ? E
    : never
  : never;

/*
 * The unions below sit in the true branch of `B extends unknown`. A union that a type alias
 * returns directly keeps the alias name, so hovers and messages would show
 * `BoundServices<...>` instead of the services.
 */

/** Internal: the handler's error, including the faults the bound handler raises. */
export type BoundError<B> = B extends unknown ? ProcessError<B> | PrepareError<B> : never;

/** Internal: the handler's services. */
export type HandlerServices<B> = B extends {
  readonly process: (...args: any) => Effect.Effect<any, any, infer R>;
}
  ? R
  : never;

/** Internal: the write path's services. */
export type WriteServices<B> = B extends { readonly writePath: WritePath<infer Q> } ? Q : never;

/** Internal: the services of the output streams. */
export type OutputServices<B> = B extends unknown ? StreamServices<B> | AcceptedServices<B> : never;

type StreamServices<B> = B extends { readonly streams?: infer M }
  ? M extends Readonly<Record<string, Streamsy.Address<unknown, infer OR>>>
    ? OR
    : never
  : never;

type AcceptedServices<B> = B extends { readonly accepted?: infer A }
  ? A extends Streamsy.Address<Frontier.Event, infer OR>
    ? OR
    : never
  : never;

/**
 * Internal: every service a runner needs for a binding: the handler's, the write path's, the
 * output streams', and the input streams'.
 */
export type BoundServices<B> = B extends unknown
  ?
      | HandlerServices<B>
      | WriteServices<B>
      | StreamServices<B>
      | AcceptedServices<B>
      | InputServices<BoundInputs<B>>
  : never;
