/* oxlint-disable effecttsgo/missing-effect-context, effecttsgo/strict-effect-provide -- The negative assignments prove that a missing service is a compile error. Each closed source is its own entry point. */
// A generic function of type `typeof Projection.attach` that runs the declaration under
// `ProjectionWakeup.attach` and provides it with the services of the `Projection.attach` layer.
// Both runners state their services with one type, so the provide needs no assertion. The
// `Owned` markers of the triggers stay a separate requirement.
import { Array, Context, Effect, Layer, type Option, Schema, type Scope } from "effect";
import { Frontier, MemoryStorage, type StorageOwner, Streamsy } from "@streamsy/core";
import { Projection, ProjectionWakeup, type CheckpointStore } from "@streamsy/projection";

class Input extends Streamsy.json<Input>()("RehostTypes/Input", "rehost-types/input", {
  schema: Schema.Finite,
}) {}

class Wake extends Frontier.stream<Wake>()("RehostTypes/Wake", "rehost-types/wake") {}

class OtherWake extends Frontier.stream<OtherWake>()(
  "RehostTypes/OtherWake",
  "rehost-types/other-wake",
) {}

class Mailer extends Context.Service<Mailer, { readonly n: number }>()("RehostTypes/Mailer") {}

class Unrelated extends Context.Service<Unrelated, { readonly n: number }>()(
  "RehostTypes/Unrelated",
) {}

const triggered = Projection.process({
  id: "rehost-types-triggered",
  inputs: { input: Input },
  process: () => Effect.asVoid(Effect.service(Mailer)),
});

/** The parts of a host's wakeup that the re-host reads. */
interface Wakeup<R = never> {
  readonly name: string;
  readonly next: Effect.Effect<Option.Option<number>, unknown, R>;
  readonly run: Effect.Effect<unknown, unknown, R>;
}

type Source<R = never> = Effect.Effect<Wakeup, never, Scope.Scope | R>;

type AttachProjection = typeof Projection.attach;

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

// 1. No triggers: the laptop context closes the wakeup with only `Scope` left.
export const noTriggers: AttachProjection = (projection, options) => {
  const laptop = Projection.attach(projection, options);

  return Layer.effectDiscard(
    Effect.gen(function* () {
      const context = yield* Effect.context<Layer.Services<typeof laptop>>();

      const source: Source = ProjectionWakeup.attach(projection, { ...options, triggers: [] }).pipe(
        Effect.map((wakeup) => ({
          ...wakeup,
          next: Effect.provide(wakeup.next, context),
          run: Effect.provide(wakeup.run, context),
        })),
        Effect.provide(context),
      );

      return [source];
    }),
  );
};

// 2. Concrete wake triggers: their stream services and markers are the one requirement left,
// which a local host of the wake streams provides.
const wakeGroup = Streamsy.group(Wake, OtherWake);

type WakeHost = Streamsy.Host<typeof wakeGroup>;

const wakeTriggers = new Map<string, ReadonlyArray<(typeof wakeGroup)["streams"][number]>>([
  ["rehost-types-triggered", [Wake]],
]);

const collect = () => {
  const sources: Array<Source<WakeHost>> = [];

  const attach: AttachProjection = (projection, options) => {
    const laptop = Projection.attach(projection, options);

    return Layer.effectDiscard(
      Effect.gen(function* () {
        const context = yield* Effect.context<Layer.Services<typeof laptop>>();
        const triggers = wakeTriggers.get(projection.id) ?? [];
        const attached = ProjectionWakeup.attach(projection, { ...options, triggers });

        const source: Source<WakeHost> = attached.pipe(
          Effect.map((wakeup) => ({
            ...wakeup,
            next: Effect.provide(wakeup.next, context),
            run: Effect.provide(wakeup.run, context),
          })),
          Effect.provide(context),
        );

        sources.push(source);
      }),
    );
  };

  return { attach, sources };
};

const swapped = collect();

export const swappedGraph = swapped.attach(triggered, { triggers: [OtherWake] });

export const swappedClosed: ReadonlyArray<Effect.Effect<unknown, never, Scope.Scope>> = Array.map(
  swapped.sources,
  (source) =>
    source.pipe(Effect.provide(MemoryStorage.layer(Streamsy.group(Input, Wake, OtherWake)))),
);

// 3. Passing the caller's triggers through leaves their `Owned` markers: the laptop context
// does not hold them, because `Projection.attach` follows a remote trigger over its wire.
export const passThrough: AttachProjection = (projection, options) => {
  const laptop = Projection.attach(projection, options);

  return Layer.effectDiscard(
    Effect.gen(function* () {
      const context = yield* Effect.context<Layer.Services<typeof laptop>>();

      // @ts-expect-error the Owned markers of the triggers are not in the laptop context
      const source: Source = ProjectionWakeup.attach(projection, options).pipe(
        Effect.map((wakeup) => ({
          ...wakeup,
          next: Effect.provide(wakeup.next, context),
          run: Effect.provide(wakeup.run, context),
        })),
        Effect.provide(context),
      );

      return [source];
    }),
  );
};

// 4. Soundness: a generic laptop context does not count as holding every service.
export const soundness: AttachProjection = (projection, options) => {
  const laptop = Projection.attach(projection, options);

  return Layer.effectDiscard(
    Effect.gen(function* () {
      const context = yield* Effect.context<Layer.Services<typeof laptop>>();
      const provided = Effect.provide(Effect.service(Unrelated), context);

      // @ts-expect-error nothing provides Unrelated
      const closed: Effect.Effect<unknown> = provided;

      const open: Effect.Effect<unknown, never, Unrelated> = provided;

      return [closed, open];
    }),
  );
};

// 5. A concrete declaration: the wakeup's keys, and one service type for `next` and `run`.
const concrete = ProjectionWakeup.attach(triggered, { triggers: [Wake] });

type Concrete = Effect.Success<typeof concrete>;

const laptop = Projection.attach(triggered);

type RunnerServices = CheckpointStore | Input | Mailer;

export type Checks = [
  Assert<
    Same<
      keyof Concrete,
      "name" | "next" | "retryable" | "run" | "bind" | "changed" | "retry" | "deferred"
    >
  >,
  Assert<Same<Effect.Services<Concrete["next"]>, RunnerServices>>,
  Assert<Same<Effect.Services<Concrete["run"]>, RunnerServices>>,
  Assert<Same<Effect.Services<Concrete["deferred"]>, never>>,
  Assert<
    Same<Effect.Services<typeof concrete>, Scope.Scope | StorageOwner | Wake | Streamsy.Owned<Wake>>
  >,
  Assert<Same<Layer.Services<typeof laptop>, StorageOwner | RunnerServices>>,
];
