import { Clock, Effect, Option, type Schedule, type Scope } from "effect";
import type { InputMap } from "./batch.ts";
import type { DecodedParams } from "./declaration.ts";
import type { Executable } from "./executable.ts";
import { runnerOf, type Attachable } from "./runner.ts";
import { retryable } from "./failure.ts";
import { ProjectionRetry } from "./retry.ts";
import {
  requireOwnedTriggers,
  type AnyAttachable,
  type AttachOptions,
  type AttachParams,
  type AttachServices,
  type OwnedTriggers,
  type TriggerServices,
} from "./attach.ts";
import type { FrontierStream } from "./frontier-projection.ts";
import { registerRunner, type RunnerStatus } from "./registry.ts";
import { type StorageFault, StorageOwner } from "@streamsy/core";

// Structural host contract: projection never imports the serve package.
interface WakeupHost {
  readonly reconcile: Effect.Effect<void>;
  readonly retry: Effect.Effect<void>;
  readonly state: Effect.Effect<{
    readonly failures: number;
    readonly retryAt: Option.Option<number>;
  }>;
}

/** Internal: `ProjectionWakeup.attach`, typed by the declaration's parameters. */
const attachDeclaration = <
  I extends InputMap,
  E,
  R,
  Q,
  Result,
  OR = never,
  HE = never,
  HR = never,
  Params extends DecodedParams = DecodedParams,
  BE = never,
  BR = never,
  const T extends ReadonlyArray<FrontierStream<{}>> = readonly [],
>(
  projection: Attachable<Executable<I, E, R, Q, Result, unknown, OR>, HE, HR, Params>,
  options: AttachOptions<NoInfer<Params>, BE, BR, T> = {},
) => {
  const runner = runnerOf(projection, options, true, "wakeup");

  return Effect.gen(function* () {
    // Each trigger class and its Owned marker are requirements; the runner then checks the owner.
    yield* requireOwnedTriggers(options.triggers);

    const { next, drain, deferred, status, schedule, rescan, retry, failed } = yield* runner;
    let host: WakeupHost | undefined;
    let running = false;
    let lastPassAt = Option.none<number>();

    const changed: Effect.Effect<void> = yield* registerRunner(yield* StorageOwner, {
      id: projection.id,
      generation: projection.generation,
      status: Effect.gen(function* () {
        const state =
          host === undefined ? { failures: 0, retryAt: Option.none<number>() } : yield* host.state;

        return {
          projection: projection.id,
          state: running
            ? "running"
            : Option.isSome(state.retryAt)
              ? "retrying"
              : state.failures > 0
                ? "failed"
                : "running",
          failures: state.failures,
          retryAt: running ? Option.none<number>() : state.retryAt,
          lastPassAt,
          ...(yield* status),
        } satisfies RunnerStatus;
      }),
      failed,
      schedule: (binding) =>
        schedule(binding).pipe(Effect.andThen(request), Effect.uninterruptible),
      rescan: (stream) => rescan(stream).pipe(Effect.andThen(request), Effect.uninterruptible),
      retry: (binding) =>
        retry(binding).pipe(
          Effect.tap(() => request),
          Effect.uninterruptible,
        ),
    });

    const request = Effect.gen(function* () {
      if (host === undefined) return;
      yield* host.retry;
      yield* host.reconcile;
      yield* changed;
    });

    return {
      name: `streamsy/projection/${encodeURIComponent(projection.id)}`,
      next,
      retryable,
      run: Effect.suspend(() => {
        running = true;

        return drain.pipe(
          Effect.ensuring(
            Clock.currentTimeMillis.pipe(
              Effect.map((at) => {
                running = false;
                lastPassAt = Option.some(at);
              }),
            ),
          ),
        );
      }),
      bind: (bound: WakeupHost) =>
        Effect.sync(() => {
          host = bound;
        }),
      changed,
      retry: options.passRetry ?? (yield* ProjectionRetry),
      deferred,
    };
  });
};

/**
 * Local commits choose bindings; each alarm drains the same runner used by
 * Projection.attach. Acquire it in the object layer's scope, before any
 * request writes. Triggers must belong to this storage owner. A provided trigger
 * service on another owner dies at attach with a RangeError naming its stream;
 * remote trigger followers require the process host, Projection.attach.
 * On acquire, startup replays from the checkpoint inventory or `options.bindings`
 * are queued for the alarm on this object.
 *
 * Durable by default: each commit writes a pending mark for its bindings in
 * the same transaction, so an eviction or a deploy between the commit and the
 * alarm loses no work. The host's acquire reconcile reads the marks and arms
 * the alarm, including recorded process timer deadlines. A start makes stopped marks due once; a still-broken binding
 * stops again. Stopped marks alone arm no alarm. Pass `durable: false` for private memory marks and timers that reset on eviction until the binding's next input.
 * A wake during backoff waits; a stopped timer fires late after retry or restart.
 * Return a time after unit.due to avoid repeatedly running a passed deadline.
 * The requirements come from the declaration `D` and its binding, as for `Projection.attach`.
 */
const attach: <
  D extends AnyAttachable,
  BE = never,
  BR = never,
  const T extends ReadonlyArray<FrontierStream<{}>> = readonly [],
>(
  projection: D,
  options?: AttachOptions<AttachParams<D>, BE, BR, T>,
) => Effect.Effect<
  {
    name: string;
    next: Effect.Effect<Option.Option<number>, StorageFault, AttachServices<D, BR>>;
    retryable: typeof retryable;
    run: Effect.Effect<{ more: boolean }, StorageFault, AttachServices<D, BR>>;
    bind: (bound: WakeupHost) => Effect.Effect<void>;
    changed: Effect.Effect<void>;
    retry: Schedule.Schedule<unknown>;
    deferred: Effect.Effect<number, StorageFault>;
  },
  never,
  Scope.Scope | StorageOwner | TriggerServices<T> | OwnedTriggers<T>
> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete D, these type arguments are the ones that attachDeclaration infers from D. TS cannot relate them for a generic D.
  attachDeclaration as never;

export const ProjectionWakeup = { attach };
