/* oxlint-disable anti-slop/no-unknown-returns -- Only the implementation signature is erased; callers see the checked generic overload above it. */
import type { FrontierOutput } from "./frontier.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Entry } from "./batch.ts";
import type { Folded } from "./write/model.ts";
import {
  build,
  type FrontierServices,
  type Common,
  type Inputs,
  type Addresses,
  type StatefulDeclaration,
  type TransactionOption,
  type WriteRequirements,
  type OwnedOutputs,
} from "./declaration.ts";
import type { StateDefinition } from "./state.ts";
import type { Step } from "./step.ts";
import type { Unit } from "./unit.ts";

/**
 * Fold one entry at a time.
 *
 * Without `transaction`, the state and the offsets are saved in one compare-and-set, and the
 * binding requires `CheckpointStore`. With `transaction: true`, they are saved in the storage
 * owner's transaction, and the binding requires `StorageOwner`.
 */
export function fold<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  A = never,
  SI = never,
  E = never,
  R = never,
  T extends true | undefined = undefined,
  CR = never,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
>(
  definition: Common<C, I, W, HE, HR> &
    TransactionOption<T, CR> & {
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
  Folded<A>,
  WriteRequirements<T, CR, OwnedOutputs<{}, W>>,
  FrontierServices<W>,
  HE,
  HR
>;
export function fold(definition: Parameters<typeof build>[1]): unknown {
  return build("fold", definition);
}
