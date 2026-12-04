/* oxlint-disable anti-slop/no-unknown-returns -- Only the implementation signature is erased; callers see the checked generic overload above it. */
import type { FrontierOutput } from "./frontier.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Entry, Slices } from "./batch.ts";
import {
  build,
  type FrontierServices,
  type Common,
  type Inputs,
  type Addresses,
  type AccumulatingDeclaration,
  type OutputsWithin,
  type TransactionOption,
  type WriteRequirements,
  type OwnedOutputs,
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
  T,
  CR,
  W,
  HE,
  HR,
> = Common<C, I, W, HE, HR> &
  TransactionOption<T, CR> & {
    readonly outputs: O & OutputsWithin<C, O>;
    readonly state: StateDefinition<A, SI, StreamRoute.Params<NoInfer<C>>>;
  };

/**
 * Thread the value and collect outputs, once per entry.
 *
 * Without `transaction`, the input range and the output producer positions are pinned before
 * the append, so a retry appends no item twice. The binding requires `CheckpointStore`. With
 * `transaction: true`, the output appends, the value and the checkpoint commit together in the
 * storage owner's transaction. Every output must then be on that owner, and the binding requires
 * `StorageOwner`.
 */
export function mapAccum<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  A = never,
  SI = never,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  CR = never,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Definition<C, I, O, A, SI, T, CR, W, HE, HR> & {
    readonly mapAccum: ((
      state: NoInfer<A>,
      entry: Entry<Addresses<I>>,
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
  WriteRequirements<T, CR, OwnedOutputs<O, W>>,
  FrontierServices<W>,
  HE,
  HR
>;
export function mapAccum(definition: Parameters<typeof build>[1]): unknown {
  return build("mapAccum", definition);
}

/**
 * Compute the next value and outputs once for the whole unit batch.
 *
 * Without `transaction`, the input range and the output producer positions are pinned before
 * the append, so a retry appends no item twice. The binding requires `CheckpointStore`. With
 * `transaction: true`, the output appends, the value and the checkpoint commit together in the
 * storage owner's transaction. Every output must then be on that owner, and the binding requires
 * `StorageOwner`.
 */
export function mapAccumBatch<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  A = never,
  SI = never,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  CR = never,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Definition<C, I, O, A, SI, T, CR, W, HE, HR> & {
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
  WriteRequirements<T, CR, OwnedOutputs<O, W>>,
  FrontierServices<W>,
  HE,
  HR
>;
export function mapAccumBatch(definition: Parameters<typeof build>[1]): unknown {
  return build("mapAccumBatch", definition);
}
