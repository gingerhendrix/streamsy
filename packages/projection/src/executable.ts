import type { Effect } from "effect";
import type { Streamsy, Frontier } from "@streamsy/core";
import type { InputMap, OnOffsetGone, Slices } from "./batch.ts";
import type { Identity } from "./checkpoint-store.ts";
import type { BoundState } from "./state.ts";
import type { Unit } from "./unit.ts";
import type { GenerationOutputBindings } from "./per-generation.ts";
import type { WritePath } from "./write/model.ts";

/** Common bound declaration consumed by the kernel. */
export interface Executable<I extends InputMap, E, R, Q, Result, S = unknown, OR = never>
  extends Identity, GenerationOutputBindings {
  readonly inputs: I;
  /** By input name. An input without an entry fails. */
  readonly onOffsetGone?: Readonly<Record<string, OnOffsetGone | undefined>> | undefined;
  readonly state?: BoundState<S>;
  readonly streams?: Readonly<Record<string, Streamsy.Address<unknown, OR>>>;
  readonly accepted?: Streamsy.Address<Frontier.Event, OR>;
  /** How each unit lands. `Q` is its services: `CheckpointStore`, or `StorageOwner` in a transaction. */
  readonly writePath: WritePath<Q>;
  readonly prepare?: (batch: Slices<I>, unit: Unit) => Effect.Effect<unknown, E, Q>;
  readonly process: (
    batch: Slices<I>,
    unit: Unit,
    encoded?: string,
    // oxlint-disable-next-line anti-slop/no-unknown-parameters -- Internal transport of the declaration-typed prepare result.
    prepared?: unknown,
    attempt?: number,
  ) => Effect.Effect<Result, E, R>;
}
