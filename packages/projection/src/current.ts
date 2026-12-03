import { Effect, Record } from "effect";
import type { InputMap, InputServices, Slices } from "./batch.ts";
import type {
  BoundError,
  BoundInputs,
  BoundStateType,
  HandlerServices,
  WriteServices,
} from "./bound.ts";
import type { ProjectionFault } from "./fault.ts";
import { advance, rangesOf, restore, type Identity } from "./checkpoint-store.ts";
import type { BoundState } from "./state.ts";
import { currentState } from "./state.ts";
import { readInputs } from "./read.ts";
import { offsetsOf, type Snapshot } from "./snapshot.ts";
import { unitOf, type Unit } from "./unit.ts";
import type { WritePath } from "./write/model.ts";
import { loader } from "./write/path.ts";

/**
 * Internal: the constraint of `current`, a binding with `state:` whose handler returns the
 * folded value. The handler parameters are `never`, so a binding with generic inputs is accepted.
 */
type Folding = Identity & {
  readonly inputs: InputMap;
  readonly state: BoundState<any>;
  readonly writePath: WritePath<unknown>;
  readonly process: (
    ...args: never
  ) => Effect.Effect<{ readonly value: unknown; readonly encoded: string }, unknown, unknown>;
};

/** A bound value projection. Output items from its adapter are discarded. */
export interface CurrentProjection<Inputs extends InputMap, S, E, R, Q> extends Identity {
  readonly inputs: Inputs;
  readonly state: BoundState<S>;
  readonly writePath: WritePath<Q>;
  readonly process: (
    batch: Slices<Inputs>,
    unit: Unit,
    encoded?: string,
  ) => Effect.Effect<{ readonly value: S; readonly encoded: string }, E, R>;
}

/** Internal: `current`, typed by the binding's parameters. Internal callers use it directly. */
export const currentBinding = Effect.fn("Projection.current")(function* <
  Inputs extends InputMap,
  S,
  E,
  R,
  Q,
>(projection: CurrentProjection<Inputs, S, E, R, Q>) {
  const { record } = yield* restore(projection, loader(projection.writePath));
  let offsets = record.inputs;
  let encoded = record.state;
  let state = yield* currentState(projection, projection.state, encoded);

  while (true) {
    const page = yield* readInputs(projection.inputs, offsets);

    if (Record.isEmptyRecord(page.counts)) {
      // An empty page can still move an input off "-1" to the stream's real start.
      const snapshot: Snapshot<S, Inputs> = {
        state,
        offsets: offsetsOf<Inputs>({ inputs: advance(offsets, rangesOf(page.slices)) }),
      };

      return snapshot;
    }

    const ranges = rangesOf(page.slices);

    const unit = unitOf(projection.id, projection.generation, projection.params, ranges);

    const result = yield* projection.process(page.slices, unit, encoded);
    state = result.value;
    encoded = result.encoded;
    offsets = advance(offsets, ranges);
  }
});

/**
 * Folds the checkpoint and input tail in memory, without locks or writes.
 * Includes entries appended before the call. A growing input can delay completion.
 * Fold steps must be replayable. Pending ranges are read from committed offsets.
 * It takes a `fold` binding. The result types come from the binding `B`.
 */
export const current: <B extends Folding>(
  projection: B,
) => Effect.Effect<
  Snapshot<BoundStateType<B>, BoundInputs<B>>,
  BoundError<B> | ProjectionFault,
  WriteServices<B> | HandlerServices<B> | InputServices<BoundInputs<B>>
> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete B, the Bound* types read the same parameters that currentBinding infers from B. TS cannot relate them for a generic B.
  currentBinding as never;
