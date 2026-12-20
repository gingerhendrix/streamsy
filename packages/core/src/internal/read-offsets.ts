import type { ReadResult } from "../protocol/results.ts";

const Metadata = Symbol.for("@streamsy/core/internal/ReadOffsets");

const Horizon = Symbol.for("@streamsy/core/internal/ReadHorizon");

/** `horizon` is the trim point of the stream when the messages were read, if it has one. */
export const attachOffsets = <A extends object>(
  result: A,
  offsets: ReadonlyArray<string>,
  horizon?: string,
): A =>
  Object.defineProperties(result, {
    [Metadata]: { value: offsets, enumerable: false },
    [Horizon]: { value: horizon, enumerable: false },
  });

/** The trim point that `attachOffsets` recorded. Undefined too when the result has no metadata. */
export const horizonOf = (result: Pick<ReadResult, "messages">): string | undefined => {
  if (!(Horizon in result)) return undefined;

  // SAFETY: only attachOffsets writes this private read metadata.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: attachOffsets writes the storage horizon under the shared private symbol.
  return result[Horizon] as string | undefined;
};

/** Copy the trim point that `attachOffsets` recorded on `source` to a result built from it. */
export const keepHorizon = <A extends object>(
  target: A,
  source: Pick<ReadResult, "messages">,
): A =>
  Horizon in source
    ? Object.defineProperty(target, Horizon, { value: horizonOf(source), enumerable: false })
    : target;

export const offsetsOf = (
  result: Pick<ReadResult, "messages">,
): ReadonlyArray<string> | undefined => {
  if (!(Metadata in result)) return undefined;

  // SAFETY: only attachOffsets writes this private read metadata.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: attachOffsets writes storage offsets under the shared private symbol.
  return result[Metadata] as ReadonlyArray<string>;
};
