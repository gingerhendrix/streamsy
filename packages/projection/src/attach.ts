import { Clock, Duration, Effect, Exit, Layer, Option, Pull, Schedule, Schema } from "effect";
import { type StorageFault, StorageOwner } from "@streamsy/core";
import type { OwnedEach } from "@streamsy/core/internal";
import type { InputMap, InputServices } from "./batch.ts";
import type { DecodedParams } from "./declaration.ts";
import type { Executable } from "./executable.ts";
import type { BoundServices, Runnable } from "./bound.ts";
import { runnerOf, type Attachable } from "./runner.ts";
import { registerRunner, type RunnerStatus } from "./registry.ts";
import { retryable } from "./failure.ts";
import { ProjectionRetry } from "./retry.ts";
import type { FrontierStream } from "./frontier-projection.ts";

export type { Attachable } from "./runner.ts";

/** The stream services of the trigger classes in `triggers`. */
export type TriggerServices<T extends ReadonlyArray<FrontierStream<{}>>> = T[number]["Identifier"];

/** The `Streamsy.Owned` markers of the trigger classes, which `ProjectionWakeup.attach` requires. */
export type OwnedTriggers<T extends ReadonlyArray<FrontierStream<{}>>> = OwnedEach<
  TriggerServices<T>
>;

/**
 * Look up each trigger class's service, with each class and its `Owned` marker in the
 * requirements. The wakeup host follows no trigger over a wire, so each must be on its owner.
 */
export const requireOwnedTriggers = <T extends ReadonlyArray<FrontierStream<{}>>>(
  triggers: T | undefined,
): Effect.Effect<void, never, TriggerServices<T> | OwnedTriggers<T>> => requireTriggers(triggers);

/** Look up each trigger class's service, with each class in the requirements. */
export const requireTriggers = <T extends ReadonlyArray<FrontierStream<{}>>>(
  triggers: T | undefined,
): Effect.Effect<void, never, TriggerServices<T>> =>
  Effect.forEach(triggers ?? [], (trigger: T[number]) => Effect.service(trigger), {
    discard: true,
  });

export interface AttachOptions<
  Params = DecodedParams,
  E = never,
  R = never,
  T extends ReadonlyArray<FrontierStream<{}>> = ReadonlyArray<FrontierStream<{}>>,
> {
  /**
   * Decoded params to consider for startup replay. Defaults to the checkpoint
   * inventory when it is available. An explicit list uses this declaration's
   * id and generation to check for existing checkpoints.
   */
  readonly bindings?: Effect.Effect<ReadonlyArray<Params>, E, R>;
  /**
   * Fixed-address frontier stream classes whose source ids request binding runs. Each class
   * is a requirement of the attach layer. Its service on this storage owner is local; on
   * another owner it is remote, so provide that class through Protocol.bind.
   * Projection.attach follows remote triggers in scope; ProjectionWakeup.attach
   * accepts only triggers on its own owner. Cursors persist in both modes.
   */
  readonly triggers?: T;
  /** Units for each binding in one run. Default 100. */
  readonly limit?: number;
  /**
   * Timing only. The runner calls the schedule once per retryable failed pass with no input.
   * Paces retryable failures reading marks, cursors or triggers. Retryable binding
   * failures use the declaration's binding retry policy. Non-retryable faults stop their unit.
   * Defaults to capped, jittered exponential backoff.
   */
  readonly passRetry?: Schedule.Schedule<unknown>;
  /**
   * Keep a pending mark for each binding in the storage owner, written in the
   * transaction of the commit that needs the run. After a restart or an
   * eviction, the runner finds the marks and runs those bindings. Otherwise
   * pending work, timers, binding backoff and stops live only for this runner.
   * A non-durable timer loses its wake on restart until its next input.
   * Needs a local memory or SQL storage layer.
   *
   * Default: false for `Projection.attach`, true for `ProjectionWakeup.attach`.
   */
  readonly durable?: boolean;
  /** The due marks that one drain pass reads. Default 25. */
  readonly batch?: number;
  /** Bindings run at once. Default 1. Must be a positive safe integer. */
  readonly concurrency?: number;
}

/** A defect of one drain pass, captured for logging with typed failures. */
class PassDefect extends Schema.TaggedError<PassDefect, { readonly brand: unique symbol }>()(
  "PassDefect",
  {
    defect: Schema.Defect(),
  },
) {}

/** Internal: `attach`, typed by the declaration's parameters. */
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
): Layer.Layer<
  never,
  never,
  StorageOwner | R | Q | OR | HR | InputServices<I> | BR | TriggerServices<T>
> => {
  const runner = runnerOf(projection, options);

  return Layer.effectDiscard(
    Effect.gen(function* () {
      const {
        wait,
        drain,
        status,
        schedule,
        rescan,
        retry,
        failed,
        interruptDelay,
        resume,
        follow,
      } = yield* runner;

      const policy = options.passRetry ?? (yield* ProjectionRetry);
      const step = yield* Schedule.toStep(policy);
      yield* follow(policy);

      type Status = {
        state: RunnerStatus["state"];
        failures: number;
        retryAt: Option.Option<number>;
        lastPassAt: Option.Option<number>;
        step: typeof step;
      };

      const current: Status = {
        state: "running",
        failures: 0,
        retryAt: Option.none<number>(),
        lastPassAt: Option.none<number>(),
        step,
      };

      const changed = yield* registerRunner(yield* StorageOwner, {
        id: projection.id,
        generation: projection.generation,
        schedule,
        rescan,
        retry,
        failed,
        status: status.pipe(
          Effect.map((runnerStatus): RunnerStatus => ({
            projection: projection.id,
            state: current.state,
            failures: current.failures,
            retryAt: current.retryAt,
            lastPassAt: current.lastPassAt,
            ...runnerStatus,
          })),
        ),
      });

      // A wait reads marks, so a failed read retries like a failed drain.
      yield* Effect.gen(function* () {
        let requested = false;

        while (true) {
          current.state = "running";
          current.retryAt = Option.none();

          const exit: Exit.Exit<{ readonly more: boolean }, StorageFault | PassDefect> =
            yield* Effect.exit(
              (requested ? Effect.void : wait).pipe(
                Effect.andThen(drain),
                Effect.catchDefect((defect) => Effect.fail(new PassDefect({ defect }))),
              ),
            );

          requested = false;

          current.lastPassAt = Option.some(yield* Clock.currentTimeMillis);

          if (Exit.isSuccess(exit)) {
            current.failures = 0;
            current.step = yield* Schedule.toStep(policy);
            yield* changed;
            continue;
          }

          current.failures += 1;
          yield* Effect.logError(`Projection.attach ${projection.id} failed`, exit.cause);

          const now = yield* Clock.currentTimeMillis;

          const delay: Option.Option<number> = yield* !retryable(exit.cause)
            ? Effect.succeedNone
            : Effect.suspend(() => current.step(now, undefined)).pipe(
                Effect.map(([, duration]) => Option.some(Duration.toMillis(duration))),
                Pull.catchDone(() => Effect.succeedNone),
                Effect.catchCause((cause) =>
                  Effect.logError(
                    `Projection.attach ${projection.id} retry schedule failed`,
                    cause,
                  ).pipe(Effect.as(Option.none<number>())),
                ),
              );

          if (Option.isSome(delay)) {
            current.state = "retrying";
            current.retryAt = Option.some((yield* Clock.currentTimeMillis) + delay.value);
            yield* changed;
            requested = yield* interruptDelay(delay.value);
          } else {
            current.state = "failed";
            yield* changed;
            // Exhaustion stops automatic retries; every request permits one more pass.
            requested = yield* resume;
          }
        }
      }).pipe(Effect.withSpan("Projection.attach"), Effect.forkScoped);
    }),
  );
};

/** Internal: the constraint of the attach runners. Any declaration of a bound projection. */
export type AnyAttachable = Attachable<Runnable, unknown, unknown, never>;

/** Internal: the binding that `singleton` or `at(params)` gives. */
export type AttachBinding<D> = D extends { readonly singleton: infer B }
  ? B
  : D extends { readonly at: (...args: never) => infer B }
    ? B
    : never;

/** Internal: the decoded params of `at(params)`, or `DecodedParams` without params. */
export type AttachParams<D> = D extends { readonly at: (params: infer P) => Runnable }
  ? P
  : DecodedParams;

/** Internal: the services of `bindingRetry.onExhausted`. */
export type ExhaustedServices<D> = D extends { readonly bindingRetry?: infer Retry }
  ? NonNullable<Retry> extends { readonly onExhausted?: infer F }
    ? NonNullable<F> extends (...args: never) => Effect.Effect<unknown, unknown, infer HR>
      ? HR
      : never
    : never
  : never;

/**
 * Internal: the services that an attach runner needs for the declaration `D`, with the
 * services `BR` of `options.bindings`. `Projection.attach` and `ProjectionWakeup.attach`
 * both use this one expression, so a generic caller can provide one to the other.
 * The `D extends unknown` wrapper makes TypeScript print the resolved union for a
 * concrete `D`, as `BoundServices` does.
 */
export type AttachServices<D, BR = never> = D extends unknown
  ? BoundServices<AttachBinding<D>> | ExhaustedServices<D> | BR
  : never;

/**
 * Run a projection whenever a local commit writes one of its inputs. The layer
 * subscribes to `StorageOwner.committed` when it is built, so build it with the
 * storage layer and before the app writes. For each written id, the input's
 * `parse` gives the params, and the runner runs `projection.at(params)`, or
 * `projection.singleton` for a projection without params.
 * The background runner also queues startup replays from the checkpoint
 * inventory or `options.bindings`.
 *
 * Use it on long-lived hosts (Bun, Node). On a Cloudflare object, use
 * `ProjectionWakeup.attach(projection)`.
 *
 * By default the set of bindings with work lives in memory. A crash after a
 * commit and before the run leaves that binding late until its source gets its
 * next write. With `durable: true`, a pending mark in storage covers that
 * window, and the layer runs due marks when it starts. Recorded process timers
 * wake at their deadline; after host suspend, a capped wait rechecks within 30 s.
 * Return a time after unit.due to avoid repeatedly running a passed deadline.
 * Inputs on another owner can use local or remote frontier streams in `triggers`.
 * A provided trigger service on another owner is read one page per pass outside
 * the local transaction; durable marks and the page cursor then commit together.
 * A scoped live-read follower signals new remote rows. Remote read failures use
 * passRetry after local bindings drain; local commits during that backoff wait
 * for it to end (up to 30 s with the default policy). Do not run
 * an attached binding under `Projection.follow` too: use one writer per key.
 *
 * ```ts
 * const app = Layer.mergeAll(Api, Projection.attach(filesFrontier)).pipe(
 *   Layer.provideMerge(BunStorage.layer(streams, { path })),
 * );
 * ```
 *
 * `Layer.mergeAll` builds its members concurrently. Merging `Api` beside
 * `Projection.attach` is safe only when `Api` writes nothing during Layer
 * construction and `app` finishes building before serving (see the "Build
 * order" section of the attach docs).
 *
 * The layer's requirements come from the declaration `D` and its binding.
 */
export const attach: <
  D extends AnyAttachable,
  BE = never,
  BR = never,
  const T extends ReadonlyArray<FrontierStream<{}>> = readonly [],
>(
  projection: D,
  options?: AttachOptions<AttachParams<D>, BE, BR, T>,
) => Layer.Layer<never, never, StorageOwner | AttachServices<D, BR> | TriggerServices<T>> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete D, these types read the same parameters that attachDeclaration infers from D. TS cannot relate them for a generic D.
  attachDeclaration as never;
