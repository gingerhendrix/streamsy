import type { Effect, Layer } from "effect";
import type { PostgresCdcError } from "./errors.ts";
import type { Collections, Options } from "./options.ts";
import type { Slots } from "./output.ts";
import { layerWith, passServices, runWith, type Service } from "./run.ts";

export type { Options, TableOptions } from "./options.ts";

export { Service, type Failure, type Interface, type Status } from "./run.ts";

export { Slots, SlotRecord } from "./output.ts";

export { dropSlot } from "./drop-slot.ts";

/**
 * Copy the publication into `options.output`, then append each committed transaction.
 * Retries the failures that can pass. Fails with `PostgresCdcError` when the connector
 * stops on a failure it does not retry.
 */
export const run = <Self, C extends Collections>(
  options: Options<Self, C>,
): Effect.Effect<never, PostgresCdcError, Self | Slots> => runWith(options, passServices);

/** Fork `run` in the layer's scope, and expose its status and its failure. */
export const layer = <Self, C extends Collections>(
  options: Options<Self, C>,
): Layer.Layer<Service, never, Self | Slots> => layerWith(options, passServices);
