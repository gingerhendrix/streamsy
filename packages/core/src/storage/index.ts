// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
export type { StorageShape } from "./storage.ts";

export { StorageOwner, type OwnerId, type StorageOwnerApi } from "./owner.ts";

export { StorageCapabilities } from "./capabilities.ts";

export {
  ProducerPrecondition,
  HeadMessage,
  Operation,
  Mutation,
  OperationResult,
  MutationApplied,
  MutationRejected,
  HeadMessages,
  Operations,
  OperationResults,
  Mutations,
} from "./mutation.ts";

export * as MemoryStorage from "./memory/streams.ts";
