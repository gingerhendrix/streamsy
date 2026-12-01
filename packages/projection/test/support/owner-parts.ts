// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Context, Effect, Layer } from "effect";
import { StorageOwner, type StorageOwnerApi, type StorageShape } from "@streamsy/core";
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
