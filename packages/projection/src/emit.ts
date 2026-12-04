/* oxlint-disable anti-slop/no-unknown-returns -- Only the implementation signature is erased; callers see the checked generic overload above it. */
import type { FrontierOutput } from "./frontier.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Entry } from "./batch.ts";
import type { Emitted } from "./write/model.ts";
import {
  build,
  type FrontierServices,
  type Common,
  type Inputs,
  type Addresses,
  type OutputDeclaration,
  type OutputsWithin,
  type TransactionOption,
  type WriteRequirements,
  type OwnedOutputs,
} from "./declaration.ts";
import type { StaticOutputMap } from "./outputs.ts";
import type { Step, Emits } from "./step.ts";
import type { Unit } from "./unit.ts";

/**
 * Emit zero or more output items for each input entry, in entry order.
 *
 * Without `transaction`, the input range and the output producer positions are pinned before
 * the append, so a retry appends no item twice. The binding requires `CheckpointStore`. With
 * `transaction: true`, the output appends and the checkpoint commit together in the storage
 * owner's transaction. Every output must then be on that owner, and the binding requires
 * `StorageOwner`.
 */
export function emit<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends StaticOutputMap = StaticOutputMap,
  X extends Emits<O> = Emits<O>,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  CR = never,
  W extends FrontierOutput | true | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Common<C, I, W, HE, HR> &
    TransactionOption<T, CR> & {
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
  WriteRequirements<T, CR, OwnedOutputs<O, W>>,
  never,
  FrontierServices<W>,
  HE,
  HR
>;
export function emit(definition: Parameters<typeof build>[1]): unknown {
  return build("emit", definition);
}
