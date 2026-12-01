// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Data, Effect, Predicate } from "effect";
import type { SqlClient } from "effect/sql";
import type { StorageShape } from "../storage/storage.ts";
import { StorageOwner, type OwnerId, type StorageOwnerApi } from "../storage/owner.ts";
import { MemoryEnlistFault, type TransactionParticipant } from "../storage/memory/boundary.ts";
import type { CommitHooksApi } from "./commit-hooks.ts";
import type { OwnerRecordsApi } from "./owner-records.ts";
import type { ProjectionMarksApi } from "./projection-marks.ts";

/**
 * The backend kind of a storage owner. `Sql`: Streamsy packages put their tables on
 * this client, in its transaction. `Memory`: Streamsy packages join the owner's
 * transaction open on this fiber with `enlist`, which fails outside it.
 */
export type OwnerBackend = Data.TaggedEnum<{
  Sql: { readonly client: SqlClient.SqlClient };
  Memory: {
    readonly enlist: (
      participant: TransactionParticipant,
    ) => Effect.Effect<void, MemoryEnlistFault>;
  };
}>;

export const OwnerBackend = Data.taggedEnum<OwnerBackend>();

/** A SQL owner's backend. */
export type SqlBackend = Data.TaggedEnum.Value<OwnerBackend, "Sql">;

/** A memory owner's backend. */
export type MemoryBackend = Data.TaggedEnum.Value<OwnerBackend, "Memory">;

/**
 * Join the memory owner's transaction open on this fiber. A SQL owner has no memory
 * transaction, so there it fails as an enlist outside the owner fiber does.
 */
export const memoryEnlist = (backend: OwnerBackend): MemoryBackend["enlist"] =>
  OwnerBackend.$match(backend, {
    Memory: ({ enlist }) => enlist,
    Sql: () => () =>
      Effect.fail(
        new MemoryEnlistFault({ message: "Enlisting requires the active memory owner fiber" }),
      ),
  });

/**
 * A key for one value on each owner. Keep the key in a module constant: each owner runs
 * `make` with its own parts once, on first use.
 */
export class OwnerSlot<A> {
  constructor(readonly make: (parts: OwnerParts) => A) {}
}

/** The adapter parts of a storage owner, for Streamsy packages. */
export interface OwnerParts {
  readonly storage: StorageShape;
  readonly records: OwnerRecordsApi;
  readonly hooks: CommitHooksApi;
  readonly marks: ProjectionMarksApi;
  readonly backend: OwnerBackend;
  /**
   * The value of `key` on this owner. The first call runs the key's `make`; later calls
   * with the same key return that value, whichever layer asks.
   */
  readonly slot: <A>(key: OwnerSlot<A>) => A;
}

/** What an adapter supplies to build a storage owner. */
export interface OwnerOptions {
  /** A short label for the owner id, such as `memory` or `sql`. */
  readonly label: string;
  readonly storage: StorageShape;
  readonly records: OwnerRecordsApi;
  readonly hooks: CommitHooksApi;
  readonly marks: ProjectionMarksApi;
  readonly backend: OwnerBackend;
  /** The owner's transaction. A SQL host maps each `SqlError` to a `StorageFault`. */
  readonly withTransaction: StorageOwnerApi["withTransaction"];
}

const PartsKey = Symbol.for("@streamsy/core/internal/StorageOwnerParts");

/** A fresh owner identity. Each call returns a value no other call returns. */
export const newOwnerId = (label: string): OwnerId =>
  // SAFETY: OwnerId is a nominal string; this function is its only constructor.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion, effecttsgo/crypto-random-uuid -- SAFETY: the brand marks values minted here; an identity minted synchronously at layer build.
  `${label}:${crypto.randomUUID()}` as OwnerId;

/** Build a storage owner from its adapter parts. Each call is a new owner. */
export const buildStorageOwner = (options: OwnerOptions): typeof StorageOwner.Service => {
  const slots = new Map<OwnerSlot<unknown>, unknown>();

  const parts: OwnerParts = {
    storage: options.storage,
    records: options.records,
    hooks: options.hooks,
    marks: options.marks,
    backend: options.backend,
    slot: <A>(key: OwnerSlot<A>): A => {
      if (slots.has(key))
        // SAFETY: only `slot` writes this map, and each key's value comes from its own make.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: a key's value always comes from its own make.
        return slots.get(key) as A;
      const value = key.make(parts);
      slots.set(key, value);

      return value;
    },
  };

  const owner = StorageOwner.of({
    id: newOwnerId(options.label),
    capabilities: options.storage.capabilities,
    withTransaction: options.withTransaction,
    committed: options.storage.committed,
  });

  return Object.defineProperty(owner, PartsKey, { value: parts, enumerable: false });
};

/** The parts a decorator can replace. */
export interface OwnerPatch {
  readonly storage?: StorageShape;
  readonly records?: OwnerRecordsApi;
  readonly hooks?: CommitHooksApi;
  readonly marks?: ProjectionMarksApi;
  readonly withTransaction?: StorageOwnerApi["withTransaction"];
}

/**
 * The same owner with some parts replaced, for decorators in tests. The id, the backend
 * and the slots stay the owner's own.
 */
export const decorateOwner = (
  owner: typeof StorageOwner.Service,
  patch: OwnerPatch,
): typeof StorageOwner.Service => {
  const parts = ownerParts(owner);
  const storage = patch.storage ?? parts.storage;

  const decorated = StorageOwner.of({
    id: owner.id,
    capabilities: storage.capabilities,
    withTransaction: patch.withTransaction ?? owner.withTransaction,
    committed: storage.committed,
  });

  return Object.defineProperty(decorated, PartsKey, {
    value: {
      ...parts,
      storage,
      records: patch.records ?? parts.records,
      hooks: patch.hooks ?? parts.hooks,
      marks: patch.marks ?? parts.marks,
    },
    enumerable: false,
  });
};

/** The adapter parts of `owner`. Dies when `buildStorageOwner` did not build it. */
export const ownerParts = (owner: typeof StorageOwner.Service): OwnerParts => {
  const parts: unknown = Predicate.hasProperty(owner, PartsKey) ? owner[PartsKey] : undefined;

  if (parts === undefined)
    throw new TypeError("This StorageOwner was not built with buildStorageOwner");

  // SAFETY: only buildStorageOwner writes this private property.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: buildStorageOwner stores a complete OwnerParts under the shared private symbol.
  return parts as OwnerParts;
};
