/* oxlint-disable anti-slop/no-unknown-returns -- Only the implementation signature is erased; callers see the checked generic overload above it. */
import type { Effect } from "effect";
import type { StorageOwner } from "@streamsy/core";
import type { FrontierOutput } from "./frontier.ts";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { Slices } from "./batch.ts";
import type { CheckpointStore, ProjectionKey } from "./checkpoint-store.ts";
import type { ProjectionFault } from "./fault.ts";
import {
  build,
  type FrontierServices,
  type FrontierResult,
  type Common,
  type Inputs,
  type Addresses,
  type HandlerOutputs,
  type RunningDeclaration,
  type OutputBound,
  type Declaration,
  type OutputsWithin,
  type OwnedOutputs,
} from "./declaration.ts";
import type { RoutedMap } from "./outputs.ts";
import type { WakeAt } from "./wake-at.ts";
import type { Unit } from "./unit.ts";

/** void unless the handler result can be a WakeAt. */
type TimerResult<A> = 0 extends 1 & A
  ? void
  : [Extract<A, WakeAt>] extends [never]
    ? void
    : void | WakeAt;

/** The third argument of `process`. */
export interface ProcessContext<Prepared = void> {
  readonly prepared: Prepared;
  /** Binding run attempt, starting at 1. Always 1 under run and follow. */
  readonly attempt: number;
}

/** The address or routed handle of each declared output. Open handles only inside `process`. */
export interface OutputsContext<O extends RoutedMap> {
  readonly outputs: HandlerOutputs<O>;
}

/**
 * Run side effects once per unit, including recorded wakes. Return `wakeAt(time)` to replace
 * the timer, or void to clear it.
 *
 * Without `transaction`, `process` is at least once. The input range is pinned, the handler
 * runs, then the offsets are saved. A crash between the two repeats the handler on the same
 * range, so make its effects idempotent with `unit.idempotencyKey`. The binding requires `CheckpointStore`.
 *
 * With `transaction: true`, the handler's writes through the storage owner's client commit
 * with the checkpoint. That form also takes `outputs`, `prepare` and `cleanup`, and the binding
 * requires `StorageOwner`.
 */
export function process<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  E = never,
  R = never,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
  A = void,
>(
  definition: Common<C, I, W, HE, HR> & {
    /** Omitted: the unit is at least once. */
    readonly transaction?: undefined;
    readonly outputs?: never;
    readonly prepare?: never;
    readonly cleanup?: never;
    readonly process: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: ProcessContext,
    ) => Effect.Effect<A, E, R>;
  },
): RunningDeclaration<
  C,
  I,
  E,
  R,
  FrontierResult<TimerResult<A>, W>,
  CheckpointStore,
  never,
  FrontierServices<W>,
  HE,
  HR
>;
/**
 * Run side effects once per unit in the storage owner's transaction. The handler's writes
 * through the owner's client, its output appends and the checkpoint commit together. Every
 * output must be on the storage owner.
 *
 * `prepare` runs at least once, before and outside the transaction, and its value is the
 * handler's `prepared`. `cleanup` runs in the owner's transaction on `forget` and `retire`.
 * See `transaction` for the nesting rules of the transaction.
 */
export function process<
  C extends StreamRoute.ParamCodecs = {},
  I extends Inputs = Inputs,
  const O extends RoutedMap = {},
  E = never,
  R = never,
  Prepared = void,
  PE = never,
  PR = never,
  CR = never,
  W extends FrontierOutput | undefined = undefined,
  HE = never,
  HR = never,
  A = void,
>(
  definition: Common<C, I, W, HE, HR> & {
    /**
     * Land each unit in the storage owner's transaction. A handler's SQL statements join it
     * when they use the storage owner's SqlClient. On the same client the unit joins an outer
     * transaction without a savepoint, and only the outer boundary's hooks and `committed`
     * subscribers see the commit. On another SQL client the unit opens its own transaction,
     * which commits first and survives an outer rollback. Use one client per database for
     * nested work: with two clients on one database, SQLite can wait until it reports a busy
     * lock, and Postgres or MySQL can wait for a row lock that the outer transaction holds.
     * Durable Object clients share the driver's transaction, so a second client joins the
     * first. Using a second object's storage on one fiber is unsupported.
     */
    readonly transaction: true;
    readonly outputs?: O & OutputsWithin<C, O>;
    readonly prepare?: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: OutputsContext<O>,
    ) => Effect.Effect<Prepared, PE, PR>;
    /** Clean up binding state in the owner's transaction on `forget` and `retire`. */
    readonly cleanup?: (key: ProjectionKey) => Effect.Effect<void, ProjectionFault, CR>;
    readonly process: (
      batch: Slices<Addresses<I>>,
      unit: Unit<StreamRoute.Params<NoInfer<C>>>,
      context: ProcessContext<Prepared> & OutputsContext<O>,
    ) => Effect.Effect<A, E, R>;
  },
): [keyof O] extends [never]
  ? RunningDeclaration<
      C,
      I,
      E | PE,
      R,
      FrontierResult<TimerResult<A>, W>,
      StorageOwner | CR | PR | OwnedOutputs<{}, W>,
      never,
      FrontierServices<W>,
      HE,
      HR
    >
  : Declaration<
      C,
      OutputBound<
        I,
        O,
        E | PE,
        R,
        FrontierResult<TimerResult<A>, W>,
        StorageOwner | CR | PR | OwnedOutputs<O, W>,
        never,
        FrontierServices<W>
      >,
      HE,
      HR
    >;
export function process(definition: Parameters<typeof build>[1]): unknown {
  return build("process", definition);
}
