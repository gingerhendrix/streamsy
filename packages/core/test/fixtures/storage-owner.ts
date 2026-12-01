// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Effect, Layer } from "effect";
import { buildStorageOwner, OwnerBackend, ownerParts } from "../../src/internal/storage-owner.ts";
import { StorageOwner } from "../../src/storage/owner.ts";
import type { StorageShape } from "../../src/storage/storage.ts";

const unused = (name: string) => () => Effect.die(new Error(`test owner has no ${name}`));

/** A storage owner over a hand-built stream storage. Its other parts die when used. */
export const testOwner = (storage: StorageShape): typeof StorageOwner.Service =>
  buildStorageOwner({
    label: "test",
    storage,
    records: {
      read: unused("records"),
      list: unused("records"),
      write: unused("records"),
      remove: unused("records"),
    },
    hooks: { beforeCommit: unused("hooks") },
    marks: {
      mark: unused("marks"),
      nextDue: unused("marks"),
      summary: unused("marks"),
      due: unused("marks"),
      read: unused("marks"),
      clear: unused("marks"),
      sleep: unused("marks"),
      remove: unused("marks"),
      fail: unused("marks"),
      retry: unused("marks"),
      resume: unused("marks"),
      failed: unused("marks"),
    },
    backend: OwnerBackend.Memory({ enlist: unused("transaction") }),
    withTransaction: (body) => body,
  });

/** Provide a hand-built stream storage as the owner's storage. */
export const storageLayer = (storage: StorageShape): Layer.Layer<StorageOwner> =>
  Layer.succeed(StorageOwner, testOwner(storage));

/** The stream storage of the owner in context. */
export const currentStorage = Effect.map(
  Effect.service(StorageOwner),
  (owner) => ownerParts(owner).storage,
);

/** Type a hand-built stream storage. */
export const storageOf = (storage: StorageShape): StorageShape => storage;
