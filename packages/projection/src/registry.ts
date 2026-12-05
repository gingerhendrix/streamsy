import {
  Array,
  Context,
  Data,
  Effect,
  Layer,
  Option,
  Predicate,
  PubSub,
  Record,
  Result,
  Stream,
  type Scope,
} from "effect";
import { type InputOffset, Offset, type StorageFault, StorageOwner } from "@streamsy/core";
import { START } from "./stored-offset.ts";
import {
  OwnerSlot,
  ownerParts,
  type MarkFailure,
  type ProjectionMarkSummary,
} from "@streamsy/core/internal";
import { savedBinding as saved, type Readable } from "./snapshot.ts";
import type { InputMap } from "./batch.ts";
import {
  GenerationMismatch,
  InvalidBinding,
  NotAttached,
  ProjectionFault,
  type ProjectionFaultReasonTag,
} from "./fault.ts";
import type { Identity } from "./checkpoint-store.ts";
import type { FrontierStream } from "./frontier-projection.ts";
import type { AttachableBinding, Matchable } from "./runner.ts";
import type { Progress } from "./run.ts";

/** Only identity and encoded params are needed; execution uses the runner's binding. */
type Binding = Pick<Identity, "id" | "params">;

type Declaration = Matchable & AttachableBinding<Binding>;

/** A declaration, as opposed to one of its bindings. */
const isDeclarationTarget = (target: Declaration | Binding): target is Declaration =>
  "singleton" in target || "at" in target;

/** Last failure of a binding, trigger stream or runner pass. */
export interface RunnerFailure {
  readonly at: number;
  readonly isRetryable: boolean;
  /** The `_tag` of the fault's reason, such as `TokenConflict`. */
  readonly reason: Option.Option<ProjectionFaultReasonTag>;
  readonly message: string;
}

/** Live binding observations with the binding's encoded params. */
export type RunnerEvent = Data.TaggedEnum<{
  Ran: {
    readonly projection: string;
    readonly params: Readonly<Record<string, string>>;
    readonly status: Progress<unknown>["status"];
    readonly units: number;
    readonly offsets: Readonly<Record<string, InputOffset>>;
    /** Next recorded process wake after this run. */
    readonly wakeAt: Option.Option<number>;
  };
  Failed: {
    readonly projection: string;
    readonly params: Readonly<Record<string, string>>;
    readonly attempts: number;
    /** Binding backoff deadline; None while stopped. */
    readonly dueAt: Option.Option<number>;
    readonly failure: RunnerFailure;
    readonly stopped: boolean;
  };
  Dropped: {
    readonly projection: string;
    readonly params: Readonly<Record<string, string>>;
  };
}>;

export const RunnerEvent = Data.taggedEnum<RunnerEvent>();

/** One live, attached runner. Process fields reset when the host restarts. */
export interface RunnerStatus {
  readonly projection: string;
  readonly state: "running" | "retrying" | "failed";
  /** Consecutive failed passes, rather than failed bindings. */
  readonly failures: number;
  /** Set while waiting for an automatic or explicitly requested pass retry. */
  readonly retryAt: Option.Option<number>;
  readonly active: number;
  readonly queued: number;
  readonly lastPassAt: Option.Option<number>;
  /** Binding marks in either durability mode. The five counts are disjoint. */
  readonly marks: ProjectionMarkSummary;
  /** Last pass failure, cleared by a successful drain. */
  readonly failure: Option.Option<RunnerFailure>;
  readonly stopped: number;
  readonly triggers: ReadonlyArray<{
    readonly stream: string;
    readonly failure: Option.Option<RunnerFailure>;
  }>;
}

export interface RegistryApi {
  readonly status: Effect.Effect<ReadonlyArray<RunnerStatus>, StorageFault>;
  /** Full snapshots after subscription and changes; failed reads are logged and skipped. */
  readonly changes: Stream.Stream<ReadonlyArray<RunnerStatus>>;
  /** Future events only. Unbounded buffering keeps slow consumers off the runner's path. */
  readonly events: Stream.Stream<RunnerEvent>;
  /**
   * Queue bindings of one projection now, overriding backoff and stops, with one wake.
   * All params are validated before writing; invalid params fail with InvalidBinding.
   * Duplicates coalesce. Empty arrays do nothing;
   * mixed projection ids die with RangeError. A later storage fault can leave earlier
   * chunks marked; repeating the request is safe. Returns before processing finishes.
   */
  readonly schedule: (
    binding: Binding | ReadonlyArray<Binding>,
  ) => Effect.Effect<void, InvalidBinding | NotAttached | StorageFault>;
  /** Reset one trigger cursor in storage to the start, clear its stop, and wake the runner.
   * Use after a fold fix. The cursor survives restart in both durability modes.
   * An unknown trigger stream dies with RangeError. First attach already reads from the start.
   */
  readonly rescan: (
    target: string | Declaration,
    trigger: FrontierStream<{}> | string,
  ) => Effect.Effect<void, NotAttached | StorageFault>;
  /**
   * Wait for the attached identity's checkpoint, subscribing before the first read.
   * Matching failed runs prompt a reread for committed progress. No timeout.
   */
  readonly awaitOffset: <Inputs extends InputMap, S = never, Q = never>(
    binding: Readable<Inputs, S, Q>,
    input: keyof Inputs & string,
    offset: InputOffset,
  ) => Effect.Effect<void, NotAttached | ProjectionFault, Q>;
  /** Stored failed bindings, stopped first, then by deadline. Default limit 100, maximum 1,000. */
  readonly failed: (
    target: string | Declaration | Binding,
    options?: { readonly limit?: number },
  ) => Effect.Effect<
    ReadonlyArray<{
      readonly params: Readonly<Record<string, string>>;
      readonly attempts: number;
      readonly dueAt: Option.Option<number>;
      readonly stopped: boolean;
      /** Stopped and the binding retry budget or schedule has ended. */
      readonly exhausted: boolean;
      readonly failure: Option.Option<MarkFailure>;
    }>,
    NotAttached | StorageFault
  >;
  /** Make failed and stopped work due now; a projection target also resumes its triggers. Returns the number of failed bindings selected. */
  readonly retry: (
    target: string | Declaration | Binding,
  ) => Effect.Effect<number, NotAttached | StorageFault>;
}

interface RegisteredRunner {
  readonly id: string;
  readonly generation: number;
  readonly status: Effect.Effect<RunnerStatus, StorageFault>;
  readonly schedule: (
    bindings: ReadonlyArray<Binding>,
  ) => Effect.Effect<void, InvalidBinding | StorageFault>;
  readonly rescan: (stream: string) => Effect.Effect<void, StorageFault>;
  readonly retry: (binding?: Binding) => Effect.Effect<number, StorageFault>;
  readonly failed: (limit: number, binding?: Binding) => ReturnType<RegistryApi["failed"]>;
}

interface Registration {
  readonly registry: RegistryApi;
  readonly register: (runner: RegisteredRunner) => Effect.Effect<void, never, Scope.Scope>;
  readonly publish: Effect.Effect<void>;
  readonly event: (event: RunnerEvent) => Effect.Effect<void>;
}

/** Optional in-process view of Projection.attach runners. */
export class Registry extends Context.Service<Registry, RegistryApi>()(
  "@streamsy/projection/Registry",
) {
  /** Match a binding's projection id and encoded params, independent of key order. */
  static readonly isFor =
    (binding: Binding) =>
    (event: RunnerEvent): boolean =>
      event.projection === binding.id &&
      Record.size(event.params) === Record.size(binding.params) &&
      Array.every(Record.toEntries(binding.params), ([key, value]) => event.params[key] === value);

  /**
   * The runners attached to the storage owner. The state lives on the owner, so this
   * layer can sit anywhere beside the attach layers, and building it twice is harmless.
   */
  static readonly layer: Layer.Layer<Registry, never, StorageOwner> = Layer.effect(
    this,
    Effect.map(StorageOwner, (owner) => registrationOf(owner).registry),
  );
}

/**
 * The runners attached to one storage owner and their observations. Every
 * `Registry.layer` over the owner is a view of this one state.
 */
const RegistrySlot = new OwnerSlot<Registration>(() => {
  const runners = new Map<string, RegisteredRunner>();
  // A PubSub needs no services, so the slot builds it synchronously.
  const updates = Effect.runSync(PubSub.sliding<void>(1));
  const events = Effect.runSync(PubSub.unbounded<RunnerEvent>());

  const status = Effect.suspend(() => Effect.forEach(runners.values(), (runner) => runner.status));

  const find = (target: string | Declaration | Binding) =>
    Effect.suspend(() => {
      const id = Predicate.isString(target) ? target : target.id;
      const found = Option.fromUndefinedOr(runners.get(id));

      return Effect.fromOption(found).pipe(
        Effect.mapError(() => new NotAttached({ projection: id })),
      );
    });

  // Snapshot reads belong to subscribers, never to the projection pass.
  const publish = PubSub.publish(updates, undefined).pipe(Effect.asVoid);

  const snapshot = status.pipe(
    Effect.asSome,
    Effect.catch((fault) =>
      Effect.logWarning("Projection.Registry changes snapshot failed", fault).pipe(
        Effect.as(Option.none<ReadonlyArray<RunnerStatus>>()),
      ),
    ),
  );

  // Eager acquisition matters: a run between subscription and the first pull is retained.
  const observations = Stream.fromPull(Effect.map(PubSub.subscribe(events), PubSub.takeAll)).pipe(
    Stream.scoped,
  );

  const registry = Registry.of({
    status,
    events: observations,
    awaitOffset: Effect.fn("Projection.Registry.awaitOffset")(function* <
      Inputs extends InputMap,
      S = never,
      Q = never,
    >(binding: Readable<Inputs, S, Q>, input: keyof Inputs & string, offset: InputOffset) {
      // Every checkpoint is at or after "-1". A real offset is reached by an equal or later one.
      const reached = (value: InputOffset | undefined) =>
        value !== undefined &&
        (offset === START || (value !== START && Offset.compare(value, offset) >= 0));

      return yield* Effect.scoped(
        Effect.gen(function* () {
          const runner = yield* find(binding);

          if (runner.generation !== binding.generation)
            return yield* new ProjectionFault({
              phase: "load",
              reason: new GenerationMismatch({
                message: `Attached generation of ${binding.id} is ${runner.generation}, but the binding uses generation ${binding.generation}`,
              }),
            });

          const pull = yield* Stream.toPull(observations);
          const checkpoint = yield* saved(binding);

          if (reached(checkpoint.offsets[input])) return yield* Effect.void;

          return yield* Stream.fromPull(Effect.succeed(pull)).pipe(
            Stream.filter(Registry.isFor(binding)),
            Stream.mapEffect(
              RunnerEvent.$match({
                Ran: (event) => Effect.succeed(reached(event.offsets[input])),
                Failed: () =>
                  saved(binding).pipe(Effect.map((value) => reached(value.offsets[input]))),
                Dropped: () => Effect.succeed(false),
              }),
            ),
            Stream.filter((satisfied) => satisfied),
            Stream.runHead,
            Effect.flatMap((event) => (Option.isSome(event) ? Effect.void : Effect.never)),
          );
        }),
      );
    }),
    schedule: Effect.fn("Projection.Registry.schedule")(function* (
      binding: Binding | ReadonlyArray<Binding>,
    ) {
      const bindings = "id" in binding ? [binding] : binding;
      const first = bindings[0];

      if (first === undefined) return yield* Effect.void;

      if (Array.some(bindings, (item) => item.id !== first.id))
        return yield* Effect.die(new RangeError("schedule bindings must have one projection id"));
      const runner = yield* find(first);
      yield* runner.schedule(bindings);

      return undefined;
    }),
    rescan: Effect.fn("Projection.Registry.rescan")(function* (
      target: string | Declaration,
      trigger: FrontierStream<{}> | string,
    ) {
      const runner = yield* find(target);
      yield* runner.rescan(Predicate.isString(trigger) ? trigger : trigger.address({}).id);
    }),
    failed: Effect.fn("Projection.Registry.failed")(function* (
      target: string | Declaration | Binding,
      options: { readonly limit?: number } = {},
    ) {
      const limit = options.limit ?? 100;

      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1_000)
        return yield* Effect.die(new RangeError("failed limit must be an integer from 1 to 1,000"));
      const runner = yield* find(target);

      return yield* runner.failed(
        limit,
        Predicate.isString(target) || isDeclarationTarget(target) ? undefined : target,
      );
    }),
    retry: Effect.fn("Projection.Registry.retry")(function* (
      target: string | Declaration | Binding,
    ) {
      const runner = yield* find(target);

      return yield* runner.retry(
        Predicate.isString(target) || isDeclarationTarget(target) ? undefined : target,
      );
    }),
    changes: Stream.unwrap(
      Effect.gen(function* () {
        // Subscribe before the initial read, so a pass cannot fall into a gap.
        const subscription = yield* PubSub.subscribe(updates);

        return Stream.concat(
          Stream.fromEffect(snapshot),
          Stream.fromSubscription(subscription).pipe(Stream.mapEffect(() => snapshot)),
        ).pipe(Stream.filterMap((value) => Result.fromOption(value, () => undefined)));
      }),
    ),
  });

  return {
    registry,
    publish,
    event: (event) => PubSub.publish(events, event).pipe(Effect.asVoid),
    register: (runner) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          if (runners.has(runner.id))
            throw new RangeError(`Projection ${runner.id} is already attached to this registry`);
          runners.set(runner.id, runner);
        }).pipe(Effect.andThen(publish)),
        () =>
          Effect.sync(() => {
            runners.delete(runner.id);
          }).pipe(Effect.andThen(publish)),
      ).pipe(Effect.asVoid),
  };
});

/** @internal The registry state of a storage owner. */
export const registrationOf = (owner: typeof StorageOwner.Service): Registration =>
  ownerParts(owner).slot(RegistrySlot);

/** @internal Register in the attach scope and return its pass notification. */
export const registerRunner = (
  owner: typeof StorageOwner.Service,
  runner: RegisteredRunner,
): Effect.Effect<Effect.Effect<void>, never, Scope.Scope> => {
  const registration = registrationOf(owner);

  return registration.register(runner).pipe(Effect.as(registration.publish));
};
