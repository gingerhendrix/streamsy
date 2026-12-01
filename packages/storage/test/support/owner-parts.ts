import { Context, Effect } from "effect";
import { StorageOwner } from "@streamsy/core";
import { ownerParts } from "@streamsy/core/internal";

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
