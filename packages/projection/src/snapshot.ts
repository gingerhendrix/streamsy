import { Effect, Option } from "effect";
import type { InputMap } from "./batch.ts";
import { restore } from "./checkpoint-store.ts";
import type { ProjectionFault } from "./fault.ts";
import type { Identity } from "./checkpoint-store.ts";
import type { BoundState } from "./state.ts";
import { decodeState } from "./state.ts";
import type { WritePath } from "./write/model.ts";
import { loader } from "./write/path.ts";
import type { InputOffset } from "./stored-offset.ts";
import type { BoundInputs, BoundStateValue, WriteServices } from "./bound.ts";

/**
 * The accepted offset of each input, keyed by input name. The next pass reads after these.
 * An input that the binding has not read yet is at `"-1"`, the protocol's read start.
 */
export type Offsets<Inputs extends InputMap> = { readonly [K in keyof Inputs]: InputOffset };

/** The state and the offsets it is at. `state` is `undefined` when the declaration has no `state:`. */
export interface Snapshot<S, Inputs extends InputMap> {
  readonly state: S;
  readonly offsets: Offsets<Inputs>;
}

/** Internal: the offsets of a record, typed by the declared inputs. */
export const offsetsOf = <Inputs extends InputMap>(record: {
  readonly inputs: Record<string, InputOffset>;
}): Offsets<Inputs> =>
  // SAFETY: a restored or advanced record has one offset for every declared input.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Restoration supplies one offset per declared input; TS cannot infer the mapped keys from a string record.
  record.inputs as Offsets<Inputs>;

export type StateValue<S> = [S] extends [never] ? undefined : S;

/** Internal: what `saved` needs from a bound projection. */
export type Readable<Inputs extends InputMap, S, Q> = Identity & {
  readonly inputs: Inputs;
  readonly state?: BoundState<S>;
  readonly writePath: WritePath<Q>;
};

/** Internal: what `stateOf` needs to decode a stored state. */
export type Decodable<S> = Identity & { readonly state?: BoundState<S> };

/**
 * Internal: decodes one encoded state field. The result is the declared initial value
 * when no state is stored, and `undefined` when the declaration has no `state:`.
 */
export const stateOf = Effect.fnUntraced(function* <S = never>(
  projection: Decodable<S>,
  encoded: string | undefined,
): Effect.fn.Return<StateValue<S>, ProjectionFault> {
  const declared = projection.state;

  const stored =
    declared === undefined
      ? Option.none()
      : yield* decodeState(projection, declared.schema, Option.fromUndefinedOr(encoded));

  // SAFETY: the state is undefined exactly when the declaration has no state.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: The declaration supplies S exactly when state exists; TS cannot reduce StateValue for a generic S.
  return (
    declared === undefined ? undefined : Option.getOrElse(stored, declared.initial)
  ) as StateValue<S>;
});

/** Internal: `saved`, typed by the binding's parameters. Internal callers use it directly. */
export const savedBinding = Effect.fn("Projection.saved")(function* <
  Inputs extends InputMap,
  S = never,
  Q = never,
>(
  projection: Readable<Inputs, S, Q>,
): Effect.fn.Return<Snapshot<StateValue<S>, Inputs>, ProjectionFault, Q> {
  const restored = yield* restore(projection, loader(projection.writePath));
  const state = yield* stateOf(projection, restored.record.state);

  return { state, offsets: offsetsOf<Inputs>(restored.record) };
});

/**
 * Returns the last saved checkpoint: the state and offsets from one checkpoint record,
 * so the state always matches the offsets. It does not read the inputs.
 *
 * Before the first run, the state is the declared initial value and every offset is the
 * start of its input. The result does not move until a runner commits a unit. Use
 * `Projection.current` to fold the inputs' tail now.
 * The result types come from the binding `B`, so a helper over `B extends Projection.Bound`
 * keeps them.
 */
export const saved: <B extends Readable<InputMap, any, unknown>>(
  projection: B,
) => Effect.Effect<
  Snapshot<BoundStateValue<B>, BoundInputs<B>>,
  ProjectionFault,
  WriteServices<B>
> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete B, the Bound* types read the same parameters that savedBinding infers from B. TS cannot relate them for a generic B.
  savedBinding as never;
