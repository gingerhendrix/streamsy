import { DurableState, StorageOwner, ZERO_OFFSET } from "@streamsy/core";
import { StateTable } from "@streamsy/projection";
import { DateTime, Effect } from "effect";
import { FolderConflict } from "./domain.ts";
import { Folders, type Folder } from "./streams.ts";

export interface Registration {
  readonly folderId: string;
  readonly title: string;
  readonly txid: string;
}

/** One row for each registered folder. `StateTable.migrate` must run first. */
export const foldersTable = StateTable.define(Folders).singleton;

/**
 * Add one folder to the registry. The table sync, the title check and the append
 * run in one transaction, and the append expects the offset that the table read.
 * A repeated create with the same title answers the registered folder.
 *
 * `beforeAppend` runs in the same transaction, only for a new folder. The Bun
 * host creates the folder's `Files` stream there. The Worker creates it before
 * this call, in the folder object.
 */
export const registerFolder = Effect.fn("Folder.register")(function* <E = never, R = never>(
  input: Registration,
  beforeAppend: Effect.Effect<void, E, R> = Effect.void,
) {
  const folders = (yield* Folders).singleton;
  const boundary = yield* StorageOwner;

  return yield* boundary.withTransaction(
    Effect.gen(function* () {
      // The rows lag the stream until a sync.
      yield* foldersTable.sync();
      const { offset, value: existing } = yield* foldersTable.get("folder", input.folderId);

      if (existing !== undefined) {
        if (existing.title !== input.title)
          return yield* new FolderConflict({ message: "Folder title differs" });

        return existing;
      }

      yield* beforeAppend;
      const value: Folder = { folderId: input.folderId, title: input.title };
      const timestamp = DateTime.formatIso(yield* DateTime.now);

      const changes = DurableState.changes(Folders, [
        DurableState.upsert("folder", value, { headers: { txid: input.txid, timestamp } }),
      ]);

      // A table that has read nothing is at "-1". The head of an empty stream is the zero offset.
      yield* folders.append(changes, { expectedOffset: offset === "-1" ? ZERO_OFFSET : offset });

      return value;
    }),
  );
});
