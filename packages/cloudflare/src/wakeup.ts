/* oxlint-disable effecttsgo/any-unknown-in-error-context -- Wakeup.run deliberately accepts arbitrary app failures; the alarm isolates their causes. */
import {
  Array,
  Clock,
  Cause,
  Context,
  Duration,
  Effect,
  Exit,
  Option,
  Predicate,
  Pull,
  Schedule,
  type Scope,
  Semaphore,
} from "effect";
import type { StorageFault } from "@streamsy/core";
import { AlarmSlot } from "./alarm.ts";

/**
 * A bounded run that stopped at its bound returns `{ more: true }`. The
 * scheduler then re-arms at once and does not count the pass as a failure.
 */
export interface WakeupProgress {
  readonly more: boolean;
}

/** Services bound to one acquired wakeup and safe to call outside a request. */
export interface WakeupHost {
  /** Recompute the alarm from every wakeup's next deadline. */
  readonly reconcile: Effect.Effect<void>;
  /** Clear this wakeup's backoff floor without resetting its retry schedule. */
  readonly retry: Effect.Effect<void>;
  /** Consecutive failed passes and the next automatic or explicitly requested retry. */
  readonly state: Effect.Effect<{
    readonly failures: number;
    readonly retryAt: Option.Option<number>;
  }>;
}

/** One source of deadline-driven work, derived from committed state. */
export interface Wakeup<R = never> {
  readonly name: string;
  readonly next: Effect.Effect<Option.Option<number>, StorageFault, R>;
  /**
   * Bounded, idempotent work. Delivery is at least once. The permit for this
   * name is not reentrant, so a run must not call its own wakeup's `run`.
   */
  readonly run: Effect.Effect<void | WakeupProgress, unknown, R>;
  /** Timing only. The runner calls the schedule once per retryable failed pass with no input. */
  readonly retry?: Schedule.Schedule<unknown>;
  /** Return false to stop automatic run retries until WakeupHost.retry or a new acquisition. */
  readonly retryable?: (cause: Cause.Cause<unknown>) => boolean;
  /**
   * Units of work that failed and await another attempt, for `status`.
   * A durable `ProjectionWakeup` counts retry-due, backing-off and stopped marks here.
   */
  readonly deferred?: Effect.Effect<number, StorageFault, R>;
  /** Called once at acquire, before the initial alarm reconciliation. */
  readonly bind?: (host: WakeupHost) => Effect.Effect<void>;
  /** Notification after a run or failed deadline read updates the host's retry state. */
  readonly changed?: Effect.Effect<void>;
}

/** The host acquires effectful wakeups in the same scope as its storage layer. */
export type WakeupSource<R = never> =
  | Wakeup<R | Wakeups>
  | Effect.Effect<Wakeup<R | Wakeups>, never, R | Scope.Scope>;

const defaultRetry = Schedule.exponential("1 second").pipe(
  Schedule.modifyDelay(({ duration }) => Effect.succeed(Duration.min(duration, Duration.hours(1)))),
  // Jitter spreads the retries of many objects that failed together.
  Schedule.jittered,
  // Jitter ranges up to 1.2; clamp again so actual waits never exceed 1 hour.
  Schedule.modifyDelay(({ duration }) => Effect.succeed(Duration.min(duration, Duration.hours(1)))),
);

// Each acquired object supplies its own permits to requests and alarms.
const Permits = Context.Reference<ReadonlyMap<string, Semaphore.Semaphore> | undefined>(
  "@streamsy/cloudflare/WakeupPermits",
  { defaultValue: () => undefined },
);

const Guarded = Symbol.for("@streamsy/cloudflare/WakeupPermit");

const reportsMore = (value: void | WakeupProgress) =>
  Predicate.hasProperty(value, "more") && value.more;

export const Wakeup = {
  /**
   * Guard a wakeup's `run` with its name's permit. Names must be unique in
   * one object. The `streamsy/` prefix is reserved for Streamsy's own
   * wakeups, such as `streamsy/expiry`. Pick another prefix for app work,
   * for example `app/lease-timeout`.
   */
  make: <R>(wakeup: Wakeup<R>): Wakeup<R> => {
    if (Predicate.hasProperty(wakeup.run, Guarded) && wakeup.run[Guarded] === wakeup.name)
      return wakeup;

    const run = Effect.flatMap(Permits, (permits) => {
      const permit = permits?.get(wakeup.name);

      return permit === undefined ? wakeup.run : permit.withPermit(wakeup.run);
    });

    const protectedRun = Object.defineProperty(run, Guarded, { value: wakeup.name });

    return { ...wakeup, run: protectedRun };
  },
};

export class Wakeups extends Context.Service<
  Wakeups,
  {
    /**
     * Marks the current request so the host reconciles when the handler
     * returns. Call it before the handler returns. A streamed body that
     * queues work later must call `reconcile` itself.
     */
    readonly touch: Effect.Effect<void>;
    readonly reconcile: Effect.Effect<void>;
    readonly status: Effect.Effect<
      ReadonlyArray<{
        readonly name: string;
        readonly next: Option.Option<number>;
        readonly failures: number;
        /** The backoff floor. The wakeup does not run before this instant. */
        readonly retryAt: Option.Option<number>;
        /** Units awaiting another attempt after failure, including stopped projection marks. */
        readonly deferred: number;
      }>
    >;
  }
>()("@streamsy/cloudflare/Wakeups") {
  /**
   * Run these wakeups over the `AlarmSlot` in context. Call `alarm` from the
   * object's `alarm()` handler. It catches every failure. `StreamsyObject.make`
   * adds the built-in `streamsy/expiry` wakeup itself. This function adds none.
   *
   * A hand-written Durable Object class provides `AlarmSlot.native(ctx.storage)`
   * and the services its wakeups need, and keeps the scope open for the
   * instance's lifetime.
   */
  static readonly make = <R = never>(
    wakeups: ReadonlyArray<WakeupSource<R>>,
  ): Effect.Effect<
    { readonly alarm: Effect.Effect<void>; readonly wakeups: Wakeups["Service"] },
    never,
    AlarmSlot | R | Scope.Scope
  > =>
    Effect.flatMap(Effect.context<AlarmSlot | R>(), (context) => runWakeups(context, wakeups)).pipe(
      Effect.map(({ alarm, service }) => ({ alarm, wakeups: service })),
    );
}

/** Request-local marker: simultaneous requests cannot consume each other's touch. */
export const RequestTouch = Context.Reference<{ touched: boolean } | undefined>(
  "@streamsy/cloudflare/RequestTouch",
  { defaultValue: () => undefined },
);

const deadlineRetryable = (cause: Cause.Cause<StorageFault>) =>
  !Array.some(cause.reasons, (reason) => Cause.isFailReason(reason) && !reason.error.isRetryable);

/**
 * The scheduler over one context. Hosts use the returned context, which adds
 * `Wakeups` and the run permits, for every request of the same object.
 */
export const runWakeups = <R>(
  context: Context.Context<AlarmSlot | R>,
  definitions: ReadonlyArray<WakeupSource<R>>,
) =>
  Effect.gen(function* () {
    const acquired = yield* Effect.forEach(definitions, (definition) =>
      Effect.isEffect(definition)
        ? definition.pipe(Effect.provide(context))
        : Effect.succeed(definition),
    );

    const wakeups = Array.map(acquired, (wakeup) => Wakeup.make(wakeup));
    const names = new Set<string>();

    for (const wakeup of wakeups) {
      if (names.has(wakeup.name))
        return yield* Effect.die(new Error(`Duplicate wakeup name: ${wakeup.name}`));
      names.add(wakeup.name);
    }

    const permits = new Map(Array.map(wakeups, (wakeup) => [wakeup.name, Semaphore.makeUnsafe(1)]));
    const reconcilePermit = yield* Semaphore.make(1);
    const turnPermit = yield* Semaphore.make(1);

    const states = yield* Effect.forEach(wakeups, (wakeup) =>
      Effect.gen(function* () {
        const policy = wakeup.retry ?? defaultRetry;

        return {
          wakeup,
          failures: 0,
          floor: 0,
          exhausted: false,
          requested: false,
          requestedAt: 0,
          policy,
          step: yield* Schedule.toStep(policy),
        };
      }),
    );

    const slot = Context.get(context, AlarmSlot);
    // Initialized before any of the effects below are executed.
    const provided = () => Context.add(Context.add(context, Permits, permits), Wakeups, service);

    type State = (typeof states)[number];

    const changed = (state: State) =>
      (state.wakeup.changed ?? Effect.void).pipe(
        Effect.catchCause((cause) =>
          Effect.logError(`Wakeup ${state.wakeup.name} notification failed`, cause),
        ),
      );

    const backOff = (state: State, at: number, retryable = true) =>
      Effect.gen(function* () {
        state.failures += 1;

        const delay = yield* !retryable
          ? Effect.succeedNone
          : Effect.suspend(() => state.step(at, undefined)).pipe(
              Effect.map(([, duration]) => Option.some(duration)),
              Pull.catchDone(() => Effect.succeedNone),
              Effect.catchCause((cause) =>
                Effect.logError(`Wakeup ${state.wakeup.name} retry schedule failed`, cause).pipe(
                  Effect.as(Option.none<Duration.Duration>()),
                ),
              ),
            );

        state.exhausted = Option.isNone(delay);
        state.floor = Option.isSome(delay) ? at + Duration.toMillis(delay.value) : 0;
        yield* changed(state);
      });

    const recover = (state: State) =>
      Effect.gen(function* () {
        state.failures = 0;
        state.floor = 0;
        state.exhausted = false;
        state.step = yield* Schedule.toStep(state.policy);
      });

    const status = Effect.forEach(states, (state) =>
      Effect.all({
        next: state.wakeup.next,
        deferred: state.wakeup.deferred ?? Effect.succeed(0),
      }).pipe(
        Effect.map(({ next, deferred }) => ({
          name: state.wakeup.name,
          next,
          failures: state.failures,
          retryAt: state.floor > 0 ? Option.some(state.floor) : Option.none<number>(),
          deferred,
        })),
      ),
    );

    // A failing `next` must not stop other deadlines from arming. The broken
    // wakeup retries on its own backoff, which grows at most once per floor.
    const deadlineOf = (state: State, now: number) =>
      state.exhausted
        ? Effect.succeedNone
        : state.wakeup.next.pipe(
            Effect.map(Option.map((next) => Math.max(next, state.floor))),
            Effect.catchCause((cause) => {
              return Effect.gen(function* () {
                const retryable = deadlineRetryable(cause);

                if (!retryable || state.floor <= now) yield* backOff(state, now, retryable);
                yield* Effect.logError(`Wakeup ${state.wakeup.name} deadline failed`, cause);

                return state.exhausted ? Option.none<number>() : Option.some(state.floor);
              });
            }),
          );

    // A forced pass replaces the in-flight guard, which is always earlier than real work.
    const reconcileWith = (force: boolean) =>
      reconcilePermit.withPermit(
        Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          let target = Infinity;
          let kept = false;
          const requested = new Map<State, number>();

          for (const state of states) {
            const next = yield* deadlineOf(state, now);

            if (Option.isSome(next)) {
              target = Math.min(target, next.value);

              if (state.requested) requested.set(state, Math.max(next.value, now + 1));
            }
          }

          if (target === Infinity) yield* slot.clear;
          else {
            const current = yield* slot.current;

            kept =
              !force && Option.isSome(current) && now < current.value && current.value <= target;

            if (!kept) {
              if (Option.isSome(current) && current.value <= now) yield* slot.clear;
              yield* slot.arm(Math.max(target, now + 1));
            }
          }

          // Publish only after reconciliation succeeds. A kept alarm retains its
          // matching request time rather than reporting a newly computed deadline.
          for (const state of states) {
            const at = requested.get(state);

            state.requestedAt =
              at === undefined ? 0 : kept && state.requestedAt > 0 ? state.requestedAt : at;
          }
        }),
      );

    const reconcile = reconcileWith(false);

    const service = Wakeups.of({
      touch: Effect.flatMap(RequestTouch, (marker) =>
        Effect.sync(() => {
          if (marker !== undefined) marker.touched = true;
        }),
      ),
      reconcile: Effect.suspend(() => reconcile.pipe(Effect.provide(provided()), Effect.orDie)),
      status: Effect.suspend(() => status.pipe(Effect.provide(provided()), Effect.orDie)),
    });

    const alarm = turnPermit.withPermit(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* slot.arm(now + 30_000);

        for (const state of states) {
          const attempt = Effect.gen(function* () {
            if (state.exhausted || state.floor > (yield* Clock.currentTimeMillis)) return;
            const next = yield* state.wakeup.next;
            // `next` can read storage or receive committed events before answering "now".
            const at = yield* Clock.currentTimeMillis;

            if (Option.isNone(next) || next.value > at) return;
            state.requested = false;
            state.requestedAt = 0;
            const exit = yield* Effect.exit(state.wakeup.run);

            if (Exit.isFailure(exit)) {
              yield* backOff(
                state,
                yield* Clock.currentTimeMillis,
                state.wakeup.retryable?.(exit.cause) ?? true,
              );
              yield* Effect.logError(`Wakeup ${state.wakeup.name} failed`, exit.cause);

              return;
            }

            // A run that stopped at its bound made progress. Work that became
            // due during the run is new work. Only work that was due before
            // the run and is still due shows a run that changed nothing.
            const after = yield* state.wakeup.next;

            if (!reportsMore(exit.value) && Option.isSome(after) && after.value <= at)
              yield* backOff(state, yield* Clock.currentTimeMillis);
            else {
              yield* recover(state);
              yield* changed(state);
            }
          });

          yield* attempt.pipe(
            Effect.catchCause((cause) =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((at) =>
                  backOff(state, at, deadlineRetryable(cause)).pipe(
                    Effect.andThen(
                      Effect.logError(`Wakeup ${state.wakeup.name} deadline failed`, cause),
                    ),
                  ),
                ),
              ),
            ),
          );
        }
      }).pipe(
        Effect.ensuring(
          reconcileWith(true).pipe(
            Effect.catchCause((cause) => Effect.logError("Wakeup reconciliation failed", cause)),
          ),
        ),
        Effect.catchCause((cause) => Effect.logError("Wakeup alarm failed", cause)),
      ),
    );

    const complete = provided();

    for (const state of states) {
      yield* (
        state.wakeup.bind?.({
          reconcile: service.reconcile,
          retry: Effect.sync(() => {
            state.floor = 0;
            state.exhausted = false;
            state.requested = state.failures > 0;
          }),
          state: Effect.sync(() => ({
            failures: state.failures,
            retryAt:
              state.floor > 0
                ? Option.some(state.floor)
                : state.requestedAt > 0
                  ? Option.some(state.requestedAt)
                  : Option.none<number>(),
          })),
        }) ?? Effect.void
      );
    }

    // A failing `next` must not make the object unavailable. The next write or alarm retries.
    yield* reconcile.pipe(
      Effect.provide(complete),
      Effect.catchCause((cause) =>
        Effect.logError("Wakeup reconciliation at acquire failed", cause),
      ),
    );

    return { context: complete, service, alarm: alarm.pipe(Effect.provide(complete)) };
  });
