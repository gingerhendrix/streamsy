export * as Projection from "./projection.ts";

export { isFrontierCollection, unitFrontiers, validateFrontier } from "./frontier.ts";

export * as StateTable from "./state-table.ts";

export * as FoldByKey from "./fold-by-key.ts";

export { FoldByKeyError } from "./fold-by-key-error.ts";

export type { Declaration } from "./declaration.ts";

export type { CurrentProjection } from "./current.ts";

export type { DecideSpec } from "./decide.ts";

export type { OutputsContext, ProcessContext } from "./process.ts";

export type { RoutedHandle } from "./routed-outputs.ts";

export type { FollowOptions } from "./follow.ts";

export type { AttachOptions, Attachable } from "./attach.ts";

export type { RunOptions } from "./read.ts";

export type { Entry, InputMap, ItemOf, Slice, Slices } from "./batch.ts";

export type { PassResult, Progress } from "./run.ts";

export type { Offsets, Snapshot } from "./snapshot.ts";

export type { Step, Emits } from "./step.ts";

export type { StateDefinition, StateSchema, Initial } from "./state.ts";

export type { Range, Unit } from "./unit.ts";

export {
  CheckpointStore,
  type CheckpointStoreApi,
  type Identity,
  type Loaded,
  type ProjectionKey,
  type RouteRecords,
  type RoutedStreamRecord,
} from "./checkpoint-store.ts";

export {
  GenerationMismatch,
  HistoryUnavailable,
  IdentityMismatch,
  InvalidBinding,
  InvalidRecord,
  InvalidSource,
  NonRetryable,
  NotAttached,
  OutputRejected,
  ProjectionFault,
  ProjectionFaultReason,
  type ProjectionFaultReasonTag,
  RangeUnreproducible,
  RetiredGeneration,
  SupersededGeneration,
  TokenConflict,
  UnsupportedComposition,
} from "./fault.ts";

export { Transaction } from "./transaction.ts";

export { StateTableBackend } from "./state-table-backend.ts";

export * as Commit from "./commit.ts";

export {
  HandlerFailed,
  type Folded,
  type Emitted,
  type Accumulated,
  type OutputBatch,
} from "./commit.ts";

export { CheckpointRecord } from "./checkpoint-store.ts";

export { ProjectionRetry } from "./retry.ts";

export { ProjectionWakeup } from "./wakeup.ts";

export {
  RunnerEvent,
  type RegistryApi,
  type RunnerStatus,
  type RunnerFailure,
} from "./registry.ts";

export type { FrontierStream } from "./frontier-projection.ts";

export type { WakeAt } from "./wake-at.ts";
