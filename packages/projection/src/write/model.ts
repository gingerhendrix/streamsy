import { Data, type Effect, Schema } from "effect";
import type { StreamAddress } from "@streamsy/core";
import type { CheckpointRecord, Loaded, ProjectionKey } from "../checkpoint-store.ts";
import type { ProjectionFault } from "../fault.ts";
import type { PinnedRange, QuietSlice, Unit } from "../unit.ts";
import type { ResolvedOutput } from "./internal.ts";

/** The constructor that built a binding. With `transaction`, it selects how a unit lands. */
export type Kind = "fold" | "process" | "emit" | "mapAccum" | "mapAccumBatch";

/** Type-only key of the services a write path needs. Nothing sets it at run time. */
declare const Requires: unique symbol;

/**
 * How the units of a binding land. The constructor builds it from its kind and the
 * `transaction` option. Without a transaction, `fold` saves with one compare-and-set, the emit
 * kinds pin their producer positions, and `process` pins its range. A `fold` or `process` with a
 * frontier stream pins producer positions like the emit kinds, because the stream is an output.
 * With a transaction, every write joins the storage owner's transaction.
 *
 * `Q` is the services of the path: `CheckpointStore` by default, `StorageOwner` and the
 * cleanup's services with a transaction.
 */
export interface WritePath<out Q> {
  readonly kind: Kind;
  readonly transaction: boolean;
  /** True when the binding appends to a frontier stream (`frontier: Stream`). */
  readonly frontierStream?: true | undefined;
  /** Runs in the owner's transaction on forget and retire. Only with a transaction. */
  readonly cleanup?: ((key: ProjectionKey) => Effect.Effect<void, ProjectionFault, Q>) | undefined;
  readonly [Requires]?: () => Q;
}

export interface RetireRequest<R = never> {
  readonly key: ProjectionKey;
  readonly cleanup: Effect.Effect<void, ProjectionFault, R>;
}

/** One unit for a write path: the handler run and what the kernel resolved for it. */
export interface Pending<Result> {
  readonly key: ProjectionKey;
  readonly unit: Unit;
  readonly loaded: Loaded;
  readonly next: CheckpointRecord;
  readonly run: Effect.Effect<Result, HandlerFailed>;
  /** The input ranges, with their counts and close flags. Pinning paths store them. */
  readonly ranges: Record<string, PinnedRange>;
  /**
   * The inputs with no range, as the handler sees them. Pinning paths store them beside the
   * ranges, so a retry rebuilds the same slices. Absent when every input has a range.
   */
  readonly quiet?: Readonly<Record<string, QuietSlice>>;
  /** Every bound output, resolved to its address and stream service. */
  readonly outputs: Readonly<Record<string, ResolvedOutput>>;
  /** The declaration's `prepare`. Only the transaction path runs it. */
  readonly prepare?: Effect.Effect<void, HandlerFailed> | undefined;
  /**
   * The outputs that get items whatever the handler returns, known before it runs. The kernel
   * sets it for a frontier stream from the unit's inputs. A `process` pins it with its range.
   */
  readonly knownOutputs?: ReadonlyArray<string>;
  /** Resolved generation-bound outputs, including the accepted stream when wrapped. */
  readonly generationOutputs?: ReadonlyMap<string, ResolvedOutput>;
}

/** Internal: wraps a handler error so a write path can tell it from its own faults. */
export class HandlerFailed extends Schema.TaggedError<
  HandlerFailed,
  { readonly brand: unique symbol }
>()("HandlerFailed", {
  error: Schema.Unknown,
}) {}

export interface Folded<S> {
  readonly _tag: "Folded";
  readonly value: S;
  readonly encoded: string;
}

export interface Emitted<O> {
  readonly _tag: "Emitted";
  readonly outputs: OutputBatch<O>;
}

export interface Accumulated<S, O> {
  readonly _tag: "Accumulated";
  readonly value: S;
  readonly encoded: string;
  readonly outputs: OutputBatch<O>;
}

/** Output names survive type erasure; each value is represented by its resolved batch entry. */
export type OutputNames = Readonly<Record<string, never>>;

/** Resolved addresses and encoded row changes, in declaration and entry order. */
export type OutputBatch<O> = {
  readonly [K in keyof O]: {
    readonly address: StreamAddress.StreamAddress<unknown>;
    readonly items: ReadonlyArray<unknown>;
  };
};

export const { Folded, Emitted, Accumulated } = Data.taggedEnum<
  Folded<unknown> | Emitted<OutputNames> | Accumulated<unknown, OutputNames>
>();
