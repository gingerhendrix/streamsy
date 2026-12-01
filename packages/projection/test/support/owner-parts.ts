// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Cause, Context, Effect, Exit, Layer, Option } from "effect";
import {
  StorageFault,
  StorageOwner,
  type StorageOwnerApi,
  type StorageShape,
} from "@streamsy/core";
import { CheckpointStore, ProjectionFault, TokenConflict } from "@streamsy/projection";
import {
  decorateOwner,
  ownerParts,
  type OwnerPatch,
  type OwnerRecordsApi,
  type ProjectionMarksApi,
} from "@streamsy/core/internal";

/** The owner in context. */
export const currentOwner = Effect.service(StorageOwner);

/** The stream storage of the owner in context. */
export const currentStorage = Effect.map(currentOwner, (owner) => ownerParts(owner).storage);

/** The records of the owner in context. */
export const currentRecords = Effect.map(currentOwner, (owner) => ownerParts(owner).records);

/** The projection marks of the owner in context. */
export const currentMarks = Effect.map(currentOwner, (owner) => ownerParts(owner).marks);

/** The commit hooks of the owner in context. */
export const currentHooks = Effect.map(currentOwner, (owner) => ownerParts(owner).hooks);

/** The adapter parts of the owner in a built context. */
export const partsOf = (context: Context.Context<StorageOwner>) =>
  ownerParts(Context.get(context, StorageOwner));

const decorate =
  (patch: OwnerPatch) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.provideServiceEffect(
      effect,
      StorageOwner,
      Effect.map(currentOwner, (owner) => decorateOwner(owner, patch)),
    );

/** Run with the owner in context, its stream storage replaced. */
export const withStorage = (storage: StorageShape) => decorate({ storage });

/** Run with the owner in context, its records replaced. */
export const withRecords = (records: OwnerRecordsApi) => decorate({ records });

/** Run with the owner in context, its projection marks replaced. */
export const withMarks = (marks: ProjectionMarksApi) => decorate({ marks });

/** Run with the owner in context, its transaction replaced. */
export const withBoundary = (boundary: Pick<StorageOwnerApi, "withTransaction">) =>
  decorate({ withTransaction: boundary.withTransaction });

/** The owner in context with its records replaced, as a layer. */
export const recordsLayer = (records: OwnerRecordsApi) =>
  Layer.effect(
    StorageOwner,
    Effect.map(currentOwner, (owner) => decorateOwner(owner, { records })),
  );

/** Checkpoint record keys are JSON arrays that start with the checkpoint namespace. */
const CHECKPOINT_PREFIX = '["streamsy.projection.v1"';

/**
 * Run with every checkpoint write failing: through a `CheckpointStore` in context, for the
 * commits that read it, and through the owner's records, for `Commit.transaction`. A
 * `conflict` failure is a `TokenConflict`; a `storage` failure is a retryable `StorageFault`.
 * `remove` fails each checkpoint removal with a retryable `StorageFault` instead.
 */
export const failCheckpointWrites =
  (
    kind: "conflict" | "storage" | "remove",
    message = kind === "remove" ? "checkpoint remove failed" : "checkpoint write failed",
  ) =>
  <A, E, R>(body: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const owner = yield* currentOwner;
      const records = ownerParts(owner).records;
      const store = yield* Effect.serviceOption(CheckpointStore);

      const fault = new StorageFault({
        operation: kind === "conflict" ? "records.conflict" : "test",
        message: kind === "conflict" ? "lost compare-and-set" : message,
        isRetryable: true,
      });

      const failing = decorateOwner(owner, {
        records: {
          ...records,
          write: (key, value) =>
            kind !== "remove" && key.startsWith(CHECKPOINT_PREFIX)
              ? Effect.fail(fault)
              : records.write(key, value),
          remove: (key) =>
            kind === "remove" && key.startsWith(CHECKPOINT_PREFIX)
              ? Effect.fail(fault)
              : records.remove(key),
        },
      });

      const withOwner = body.pipe(Effect.provideService(StorageOwner, failing));

      if (Option.isNone(store)) return yield* withOwner;

      const failed = new ProjectionFault({
        phase: "checkpoint",
        reason:
          kind === "conflict" ? new TokenConflict({ message: fault.message, cause: fault }) : fault,
      });

      return yield* withOwner.pipe(
        Effect.provideService(
          CheckpointStore,
          CheckpointStore.of(
            kind === "remove"
              ? { ...store.value, remove: () => Effect.fail(failed) }
              : { ...store.value, compareAndSet: () => Effect.fail(failed) },
          ),
        ),
      );
    });

/** The message of the defect an exit died with, if it died. */
export const defectMessage = (exit: Exit.Exit<unknown, unknown>): string | undefined => {
  if (Exit.isSuccess(exit)) return undefined;
  const defect = Cause.findDefect(exit.cause);

  return defect._tag === "Success" && defect.success instanceof Error
    ? defect.success.message
    : undefined;
};
