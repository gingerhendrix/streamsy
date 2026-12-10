import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { DurableState } from "@streamsy/core";
import { StateTable } from "@streamsy/projection";
import { Array, Effect, Layer } from "effect";
import { FolderConflict } from "../server/domain.ts";
import { foldersTable, registerFolder } from "../server/folder-registry.ts";
import { FolderStore, FolderStoreLive, Initialise } from "../server/folder-store.ts";
import { Files, Folders } from "../server/streams.ts";
import { memoryHost, sqliteHost } from "../server/storage.ts";

/** Append to the registry without `registerFolder`, so the table lags the stream. */
const appendFolder = Effect.fn("RegistryTest.append")(function* (folderId: string, title: string) {
  yield* (yield* Folders).singleton.append(
    DurableState.changes(Folders, [DurableState.upsert("folder", { folderId, title })]),
  );
});

for (const [name, storage] of [
  ["memory", memoryHost],
  ["sqlite", sqliteHost(":memory:")],
] as const) {
  const host = Layer.merge(Initialise, FolderStoreLive).pipe(Layer.provideMerge(storage));
  layer(host)(name, (it) => {
    it.effect("a create sees the folders that the table has not read yet", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const folders = (yield* Folders).singleton;
        yield* appendFolder("old-a", "A");
        yield* appendFolder("old-b", "B");
        const tail = (yield* folders.head()).offset;

        expect(yield* store.create("old-a", "A", "repeat")).toEqual({
          folderId: "old-a",
          title: "A",
        });
        expect(yield* Effect.flip(store.create("old-b", "Other", "conflict"))).toBeInstanceOf(
          FolderConflict,
        );
        // Neither answer appended.
        expect((yield* folders.head()).offset).toBe(tail);
        expect(yield* store.create("new", "New", "create")).toEqual({
          folderId: "new",
          title: "New",
        });
      }),
    );

    it.effect("without its rows the table reads the whole stream and gives the same answers", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        yield* store.create("cold-a", "A", "create-a");
        yield* store.create("cold-b", "B", "create-b");
        yield* StateTable.clear(foldersTable);
        expect((yield* foldersTable.list("folder")).rows).toEqual([]);

        expect(yield* store.create("cold-a", "A", "repeat")).toEqual({
          folderId: "cold-a",
          title: "A",
        });
        expect(yield* Effect.flip(store.create("cold-b", "B!", "conflict"))).toBeInstanceOf(
          FolderConflict,
        );
      }),
    );

    it.effect("a failed append leaves no folder, no stream and no rows", () =>
      Effect.gen(function* () {
        const files = yield* Files;
        const folders = (yield* Folders).singleton;
        yield* appendFolder("unread", "Unread");
        const before = yield* foldersTable.offset();
        const tail = (yield* folders.head()).offset;

        // A change that lands after the table was read makes the guarded append fail.
        const error = yield* Effect.flip(
          registerFolder(
            { folderId: "lost", title: "Lost", txid: "lost" },
            Effect.andThen(
              files.at({ folderId: "lost" }).create(),
              appendFolder("between", "Between"),
            ),
          ),
        );

        expect(error).toMatchObject({ _tag: "OffsetMismatch" });
        expect((yield* folders.head()).offset).toBe(tail);
        expect(yield* foldersTable.offset()).toBe(before);
        expect((yield* foldersTable.get("folder", "unread")).value).toBeUndefined();
        expect(yield* Effect.flip(files.at({ folderId: "lost" }).head())).toMatchObject({
          _tag: "StreamNotFound",
        });

        // The create works when nothing lands between.
        expect(yield* registerFolder({ folderId: "lost", title: "Lost", txid: "lost" })).toEqual({
          folderId: "lost",
          title: "Lost",
        });
      }),
    );

    it.effect("concurrent creates of new and repeated folders all register once", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const ids = Array.makeBy(33, (index) => `burst-${index}`);

        const created = yield* Effect.forEach(
          [...ids, ...ids],
          (id) => store.create(id, "Burst", `create-${id}`),
          { concurrency: "unbounded" },
        );

        expect(created).toHaveLength(ids.length * 2);

        const appended = Array.filter(
          (yield* (yield* Folders).singleton.collect()).items,
          (change) => DurableState.isChange(change) && change.key.startsWith("burst-"),
        );

        expect(appended).toHaveLength(ids.length);
      }),
    );
  });
}
