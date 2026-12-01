import { Effect, type Layer, Schema } from "effect";
import { type StorageOwner, Streamsy } from "@streamsy/core";
import { type CheckpointStore, Commit, Projection, ProjectionWakeup } from "@streamsy/projection";

class Source extends Streamsy.json<Source>()("TriggerTypes/Source", "trigger-types/:id", {
  params: { id: Schema.String },
  schema: Schema.String,
}) {}

class Trigger extends Streamsy.frontierStream<Trigger>()("TriggerTypes/Trigger", "trigger-wake", {
  params: {},
}) {}

class Other extends Streamsy.frontierStream<Other>()("TriggerTypes/Other", "trigger-other", {
  params: {},
}) {}

const declaration = Projection.process({
  id: "trigger-types",
  params: { id: Schema.String },
  inputs: { source: Source },
  commit: Commit.atLeastOnce,
  process: () => Effect.void,
});

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

const attached = Projection.attach(declaration, { triggers: [Trigger, Other] });

const untriggered = Projection.attach(declaration);

const woken = ProjectionWakeup.attach(declaration, { triggers: [Trigger] });

export type Checks = [
  // Each trigger class is a requirement of the attach layer.
  Assert<
    Same<Layer.Services<typeof attached>, StorageOwner | CheckpointStore | Source | Trigger | Other>
  >,
  Assert<Same<Layer.Services<typeof untriggered>, StorageOwner | CheckpointStore | Source>>,
  Assert<Same<Extract<Effect.Services<typeof woken>, Trigger | Other>, Trigger>>,
];

// oxlint-disable effecttsgo/missing-effect-context, effecttsgo/missing-layer-context -- These negative assignments prove a missing trigger service is a compile error.
// @ts-expect-error a host that does not provide the trigger class cannot build the attach layer
export const missingTrigger: Layer.Layer<never, never, StorageOwner | CheckpointStore | Source> =
  attached;

// @ts-expect-error the wakeup host also requires its trigger class
export const missingWakeupTrigger: Effect.Effect<
  unknown,
  never,
  StorageOwner | CheckpointStore | Source | import("effect").Scope.Scope
> = woken;

// oxlint-enable effecttsgo/missing-effect-context, effecttsgo/missing-layer-context
