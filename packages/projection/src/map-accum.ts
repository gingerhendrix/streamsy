/* oxlint-disable anti-slop/no-unknown-returns -- Only the implementation signature is erased; callers see the checked generic overload above it. */
import type { FrontierOutput } from "./frontier.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Entry, Slices } from "./batch.ts";
import type { Accumulated } from "./commit.ts";
import {
  build,
  type FrontierServices,
  type Common,
  type Inputs,
  type Addresses,
  type AccumulatingDeclaration,
  type Committing,
  type OutputsWithin,
} from "./declaration.ts";
import type { StaticOutputMap } from "./outputs.ts";
import type { StateDefinition } from "./state.ts";
import type { Step, Emits } from "./step.ts";
import type { Unit } from "./unit.ts";

type Definition<
  C extends StreamRoute.ParamCodecs,
  I extends Inputs,
  O extends StaticOutputMap,
  A,
  SI,
  P,
  Q,
  W,
  HE,
  HR,
> = Common<C, I, W, HE, HR> &
  Committing<Accumulated<NoInfer<A>, NoInfer<O>>, P, Q> & {
    readonly outputs: O & OutputsWithin<C, O>;
    readonly state: StateDefinition<A, SI, StreamRoute.Params<NoInfer<C>>>;
  };

/** Thread the value and collect outputs, once per entry. */
export function mapAccum<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  A = never,
  SI = never,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  P = never,
  Q = never,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Definition<C, I, O, A, SI, P, Q, W, HE, HR> & {
    readonly mapAccum: ((
      state: NoInfer<A>,
      entry: Entry<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
    ) => Step<readonly [A, X], E, R>) &
      (Exclude<keyof X, keyof O> extends never
        ? unknown
        : { readonly undeclaredOutput: Exclude<keyof X, keyof O> });
  },
): AccumulatingDeclaration<C, I, O, A, E, R, P, Q, FrontierServices<W>, HE, HR>;
export function mapAccum(definition: Parameters<typeof build>[1]): unknown {
  return build("mapAccum", definition);
}

/** Compute the next value and outputs once for the whole unit batch. */
export function mapAccumBatch<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  A = never,
  SI = never,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  P = never,
  Q = never,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Definition<C, I, O, A, SI, P, Q, W, HE, HR> & {
    readonly mapAccumBatch: ((
      state: NoInfer<A>,
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
    ) => Step<readonly [A, X], E, R>) &
      (Exclude<keyof X, keyof O> extends never
        ? unknown
        : { readonly undeclaredOutput: Exclude<keyof X, keyof O> });
  },
): AccumulatingDeclaration<C, I, O, A, E, R, P, Q, FrontierServices<W>, HE, HR>;
export function mapAccumBatch(definition: Parameters<typeof build>[1]): unknown {
  return build("mapAccumBatch", definition);
}
