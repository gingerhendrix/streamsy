import { layer } from "@effect/vitest";
import { expect, test } from "vitest";
import { DurableState, StorageOwner, StorageFault } from "@streamsy/core";
import { CheckpointStore, Projection, ProjectionFault, StateTable } from "@streamsy/projection";
import { Array, Effect, Layer, Option, Order } from "effect";
import {
  BlobMissing,
  DeletedFile,
  FolderConflict,
  InvalidFile,
  MissingFile,
  sha256,
  WriteConflict,
} from "../server/domain.ts";
import {
  CHECKPOINT_EVERY,
  FolderStore,
  FolderStoreLive,
  Initialise,
} from "../server/folder-store.ts";
import {
  applyFileMessage,
  emptyLog,
  filesTable,
  folderLog,
  headOf,
  RETRY_MEMORY,
} from "../server/folder-view.ts";
import { filesFrontier } from "../server/frontier.ts";
import { search } from "../server/search-index.ts";
import { Files, FolderFrontier, Folders } from "../server/streams.ts";
import { memoryHost, sqliteHost } from "../server/storage.ts";
import { storedText } from "./content.ts";
import { SqlClient } from "effect/sql";

const body = (text: string, txid: string, parent: number | null = null) =>
  Effect.map(storedText(text), (content) => ({
    ...content,
    author: "test",
    txid,
    parent,
  }));

const rowOf = (path: string) => ({
  path,
  version: 1,
  parent: null,
  hash: "a".repeat(64),
  size: 1,
  author: "test",
});

/** A file upsert as the owner writes it, for folds of the log. */
const upsert = (path: string, version: number, txid: string) =>
  DurableState.changes(Files, [
    DurableState.upsert("file", { ...rowOf(path), version }, { headers: { txid } }),
  ])[0];

test("the retry memory keeps the last RETRY_MEMORY changes of a folder, oldest out first", () => {
  let log = emptyLog();

  for (let version = 1; version <= RETRY_MEMORY + 1; version++) {
    const change = upsert(`f${version % 7}`, version, `t${version}`);

    if (change !== undefined) log = applyFileMessage(log, change);
  }

  expect(log.recent.size).toBe(RETRY_MEMORY);
  expect(log.recent.has("t1")).toBe(false);
  expect(log.recent.get("t2")).toEqual({
    path: "f2",
    version: 2,
    parent: null,
    hash: "a".repeat(64),
  });
  expect([...log.recent.keys()].at(-1)).toBe(`t${RETRY_MEMORY + 1}`);
  // A reset keeps the memory, so a retry from before it does not land again.
  log = applyFileMessage(log, { headers: { control: "reset" } });
  expect(log.recent.size).toBe(RETRY_MEMORY);

  // A change with an old version does not lower the highest one.
  const old = upsert("old", 1, "old");

  if (old !== undefined) log = applyFileMessage(log, old);
  expect(log.last).toBe(RETRY_MEMORY + 1);
});

test("the stream ids and the projection ids of stored data stay the same", () => {
  expect([search.id, filesFrontier.id, folderLog.id]).toEqual([
    "folder-index",
    "files-wake",
    "folder-sync-log",
  ]);
  expect([
    Folders.address().id,
    Files.address({ folderId: "docs" }).id,
    FolderFrontier.address().id,
  ]).toEqual(["folders", "folders/646f6373/files", "wake"]);
});

for (const [name, storage] of [
  ["memory", memoryHost],
  ["sqlite", sqliteHost(":memory:")],
] as const) {
  const host = Layer.merge(Initialise, FolderStoreLive).pipe(Layer.provideMerge(storage));
  layer(host)(name, (it) => {
    it.effect("a repeat of old content names its txid only while the retry memory holds it", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("repeat", "Repeat", "create");
        const one = yield* body("one", "first");
        const head = yield* store.commit("repeat", "a", one);
        expect(head.txid).toBe("first");
        expect(yield* store.commit("repeat", "a", { ...one, txid: "again" })).toEqual(head);

        // RETRY_MEMORY later changes push the first one out of the memory.
        yield* files.at({ folderId: "repeat" }).append(
          DurableState.changes(
            Files,
            Array.makeBy(RETRY_MEMORY, (index) =>
              DurableState.upsert(
                "file",
                { ...rowOf(`f${index}`), version: index + 2 },
                { headers: { txid: `t${index}` } },
              ),
            ),
          ),
        );
        const tail = (yield* files.at({ folderId: "repeat" }).head()).offset;
        const { txid, ...rest } = head;
        expect(txid).toBe("first");
        expect(yield* store.commit("repeat", "a", { ...one, txid: "late" })).toEqual(rest);
        expect((yield* files.at({ folderId: "repeat" }).head()).offset).toBe(tail);
        expect(headOf(emptyLog(), yield* store.read("repeat", "a"))).toEqual(rest);
      }),
    );
    it.effect("a reset clears the files and keeps the versions and the retry memory", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("reset", "Reset", "create");
        const one = yield* body("one", "first");
        const accepted = yield* store.commit("reset", "a", one);
        yield* store.commit("reset", "b", yield* body("two", "second"));
        yield* files.at({ folderId: "reset" }).append([DurableState.reset()]);

        expect(yield* Effect.flip(store.read("reset", "a"))).toBeInstanceOf(MissingFile);
        const tail = (yield* files.at({ folderId: "reset" }).head()).offset;
        expect(yield* store.commit("reset", "a", one)).toEqual(accepted);
        expect(
          yield* store.remove("reset", "b", { txid: "gone", author: "test", parent: 2 }),
        ).toEqual({});
        expect((yield* files.at({ folderId: "reset" }).head()).offset).toBe(tail);

        expect((yield* store.commit("reset", "a", { ...one, txid: "third" })).version).toBe(3);
        expect((yield* store.read("reset", "a")).version).toBe(3);
      }),
    );
    it.effect("a failed append leaves no rows behind", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        const table = filesTable.at({ folderId: "failed" });
        yield* store.create("failed", "Failed", "create");
        yield* store.commit("failed", "a", yield* body("one", "first"));
        // The table lags the stream by the first commit. A closed stream refuses the next append.
        const before = yield* table.offset();
        expect((yield* table.get("file", "a")).value).toBeUndefined();
        yield* files.at({ folderId: "failed" }).append([], { close: true });

        expect(
          yield* Effect.flip(store.commit("failed", "b", yield* body("two", "second"))),
        ).toMatchObject({ _tag: "StreamClosed" });
        expect(yield* table.offset()).toBe(before);
        expect((yield* table.list("file")).rows).toEqual([]);
        // A read does its own sync.
        expect((yield* store.read("failed", "a")).version).toBe(1);
      }),
    );
    it.effect(
      "a lost append race rolls back and runs the whole write again, four times at most",
      () =>
        Effect.gen(function* () {
          const store = yield* FolderStore;
          const files = yield* Files;
          const table = filesTable.at({ folderId: "lost" });
          yield* store.create("lost", "Lost", "create");
          yield* store.commit("lost", "a", yield* body("one", "first"));
          const before = yield* table.offset();
          const tail = (yield* files.at({ folderId: "lost" }).head()).offset;
          const rival = upsert("rival", 9, "rival");

          if (rival === undefined) throw new Error("Expected a change");

          /** A store whose first `races` appends each come after another change of the stream. */
          const racing = (races: number) => {
            const expected: Array<string | undefined> = [];

            const service = Files.of({
              ...files,
              wire: {
                ...files.wire,
                append: (id, options) =>
                  Effect.suspend(() => {
                    expected.push(options.expectedOffset);

                    return expected.length > races
                      ? files.wire.append(id, options)
                      : files
                          .at({ folderId: "lost" })
                          .append([rival])
                          .pipe(Effect.orDie, Effect.andThen(files.wire.append(id, options)));
                  }),
              },
            });

            return Layer.build(Layer.fresh(FolderStoreLive)).pipe(
              Effect.provideService(Files, service),
              Effect.map((context) => ({ context, expected })),
            );
          };

          const losing = yield* racing(4);

          const error = yield* Effect.flip(
            (yield* FolderStore.pipe(Effect.provideContext(losing.context))).commit(
              "lost",
              "b",
              yield* body("two", "second"),
            ),
          );

          expect(error).toBeInstanceOf(WriteConflict);
          // Each attempt expects the tail that it read. The rollback takes the rival with it.
          expect(losing.expected).toEqual([tail, tail, tail, tail]);
          expect((yield* files.at({ folderId: "lost" }).head()).offset).toBe(tail);
          expect(yield* table.offset()).toBe(before);
          expect((yield* table.list("file")).rows).toEqual([]);

          const winning = yield* racing(3);

          const landed = yield* (yield* FolderStore.pipe(
            Effect.provideContext(winning.context),
          )).commit("lost", "b", yield* body("two", "second"));

          expect(landed.version).toBe(2);
          expect(winning.expected).toHaveLength(4);
          expect((yield* files.at({ folderId: "lost" }).collect()).items).toHaveLength(2);
        }),
    );
    it.effect(
      "versions rise across paths; a delete is a tombstone with a version and a parent",
      () =>
        Effect.gen(function* () {
          const store = yield* FolderStore;
          const files = yield* Files;
          const folder = "opaque/雪%";
          yield* store.create(folder, "Docs", "create");
          expect(yield* store.create(folder, "Docs", "repeat")).toEqual({
            folderId: folder,
            title: "Docs",
          });
          expect(yield* Effect.flip(store.create(folder, "Other", "conflict"))).toBeInstanceOf(
            FolderConflict,
          );

          const one = yield* body("one", "one");
          const two = yield* body("two", "two");

          expect((yield* store.commit(folder, "a", one)).version).toBe(1);
          expect((yield* store.commit(folder, "b", two)).version).toBe(2);
          expect(
            yield* store.remove(folder, "a", { txid: "delete", author: "test", parent: 1 }),
          ).toEqual({ version: 3, parent: 1, txid: "delete" });
          expect(yield* Effect.flip(store.read(folder, "a"))).toEqual(
            new DeletedFile({ version: 3 }),
          );
          // A file made again names the delete as its parent.
          expect(yield* store.commit(folder, "a", { ...two, txid: "again", parent: 3 })).toEqual({
            version: 4,
            parent: 3,
            hash: two.hash,
            txid: "again",
          });
          // A parent must be a version of this folder.
          expect(
            yield* Effect.flip(store.commit(folder, "a", { ...one, txid: "future", parent: 9 })),
          ).toBeInstanceOf(InvalidFile);
          const changes = (yield* files.at({ folderId: folder }).collect()).items;
          expect(
            Array.map(changes, (change) => ("value" in change ? change.value.version : null)),
          ).toEqual([1, 2, 3, 4]);
          expect(changes[2]).toMatchObject({
            headers: { operation: "upsert", txid: "delete" },
            value: { path: "a", version: 3, parent: 1, author: "test", deleted: true },
          });
          // Replaying one event per append into another owner changes storage positions, never versions.
          yield* files.at({ folderId: "copy" }).create();

          for (const change of changes) yield* files.at({ folderId: "copy" }).append([change]);
          expect((yield* files.at({ folderId: "copy" }).collect()).items).toEqual(changes);

          // A fresh storage owner has no source offsets or owner records to consult.
          // Replay the wire changes, including their value versions, unchanged.
          const fresh = yield* Layer.build(Layer.fresh(storage));
          yield* Effect.gen(function* () {
            const destination = yield* Files;
            yield* destination.at({ folderId: folder }).create();

            for (const change of changes)
              yield* destination.at({ folderId: folder }).append([change]);
            const replayed = (yield* destination.at({ folderId: folder }).collect()).items;
            expect(replayed).toEqual(changes);
            expect(
              Array.map(replayed, (change) => ("value" in change ? change.value.version : null)),
            ).toEqual([1, 2, 3, 4]);
          }).pipe(Effect.provideContext(fresh));
        }),
    );
    it.effect(
      "a retry gets its first answer after it is overtaken; a txid for another change gets 400",
      () =>
        Effect.gen(function* () {
          const store = yield* FolderStore;
          const files = yield* Files;
          yield* store.create("retry", "Retry", "create-retry");

          const tail = () =>
            Effect.map(files.at({ folderId: "retry" }).head(), (head) => head.offset);

          const one = yield* body("one", "first");
          const accepted = yield* store.commit("retry", "a", one);
          const start = yield* tail();
          // Rule 1: the head already has this content.
          expect(yield* store.commit("retry", "a", { ...one, txid: "second" })).toEqual(accepted);
          expect(yield* tail()).toBe(start);

          // B lands from the same parent as a late retry of A. The retry does not hide B.
          const two = yield* body("two", "moved", null);
          expect((yield* store.commit("retry", "a", two)).version).toBe(2);
          const moved = yield* tail();
          expect(yield* store.commit("retry", "a", one)).toEqual(accepted);
          expect(yield* tail()).toBe(moved);
          expect((yield* store.read("retry", "a")).version).toBe(2);

          // The memory checks the path and the kind of change.
          expect(yield* Effect.flip(store.commit("retry", "b", one))).toBeInstanceOf(InvalidFile);
          expect(
            yield* Effect.flip(
              store.remove("retry", "a", { author: "test", txid: "first", parent: 1 }),
            ),
          ).toBeInstanceOf(InvalidFile);

          // A delete retry comes before rule 1, so it gets its version after the file is gone.
          const deleted = { author: "test", txid: "delete", parent: 2 };
          expect(yield* store.remove("retry", "a", deleted)).toEqual({
            version: 3,
            parent: 2,
            txid: "delete",
          });
          const deletedTail = yield* tail();
          expect(yield* store.remove("retry", "a", deleted)).toEqual({
            version: 3,
            parent: 2,
            txid: "delete",
          });
          expect(
            yield* store.remove("retry", "a", { author: "test", txid: "repeat", parent: 2 }),
          ).toEqual({});
          expect(yield* tail()).toBe(deletedTail);
        }),
    );
    it.effect("the log and the rows rebuild from the stream after both are removed", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const checkpoints = yield* CheckpointStore;
        yield* store.create("rebuild", "Rebuild", "create");
        const one = yield* body("one", "first");
        const two = yield* body("two", "second");
        yield* store.commit("rebuild", "a", one);
        yield* store.commit("rebuild", "b", two);
        yield* store.remove("rebuild", "b", { txid: "delete", author: "test", parent: 2 });
        const before = yield* store.read("rebuild", "a");
        const view = folderLog.at({ folderId: "rebuild" });
        yield* Projection.run(view);
        const saved = (yield* Projection.saved(view)).state;
        expect(saved.last).toBe(3);

        yield* checkpoints.remove(Projection.key(view));
        yield* StateTable.clear(filesTable.at({ folderId: "rebuild" }));
        expect((yield* Projection.saved(view)).state).toEqual(emptyLog());
        expect(yield* store.read("rebuild", "a")).toEqual(before);
        expect(yield* Effect.flip(store.read("rebuild", "b"))).toEqual(
          new DeletedFile({ version: 3 }),
        );
        // A cold fold gives the same log.
        expect((yield* Projection.current(view)).state).toEqual(saved);
        expect((yield* store.commit("rebuild", "b", yield* body("one", "third", 3))).version).toBe(
          4,
        );
      }),
    );
    it.effect("root paths named after Object.prototype members are ordinary files", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        yield* store.create("proto", "Proto", "create");
        const names = ["constructor", "toString", "__proto__", "hasOwnProperty", "valueOf"];

        for (const [index, path] of names.entries()) {
          expect(yield* Effect.flip(store.read("proto", path))).toBeInstanceOf(MissingFile);
          const first = yield* body(`first ${path}`, `create-${index}`);
          const created = yield* store.commit("proto", path, first);
          const second = yield* body(`second ${path}`, `update-${index}`, created.version);
          yield* store.commit("proto", path, second);
          expect((yield* store.read("proto", path)).hash).toBe(second.hash);
        }

        // A txid with such a name is an ordinary entry of the saved retry memory.
        yield* store.commit("proto", "txid", yield* body("txid", "__proto__"));
        const log = folderLog.at({ folderId: "proto" });
        yield* Projection.run(log);
        const saved = (yield* Projection.saved(log)).state;
        expect(saved.recent.get("__proto__")?.path).toBe("txid");
        const { rows } = yield* filesTable.at({ folderId: "proto" }).list("file");
        expect(
          Array.sort(
            Array.map(rows, ({ key }) => key),
            Order.String,
          ),
        ).toEqual(Array.sort(names, Order.String));
        expect((yield* store.read("proto", "__proto__")).hash).toBe(
          yield* sha256(new TextEncoder().encode("second __proto__")),
        );
        yield* store.remove("proto", "constructor", { txid: "delete", author: "test", parent: 2 });
        expect(yield* Effect.flip(store.read("proto", "constructor"))).toBeInstanceOf(DeletedFile);
      }),
    );
    it.effect("the rows and the stream hold metadata only; a read names the blob", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("meta", "Meta", "create");
        yield* store.commit("meta", "a", yield* body("alpha", "a1"));
        yield* store.commit("meta", "b", yield* body("beta", "b1"));
        const two = yield* body("alpha two", "a2", 1);
        yield* store.commit("meta", "a", two);

        const file = { path: "a", version: 3, parent: 1, hash: two.hash, size: 9, author: "test" };
        expect(yield* store.read("meta", "a")).toEqual(file);
        expect((yield* filesTable.at({ folderId: "meta" }).get("file", "a")).value).toEqual(file);

        // No change on the stream carries content.
        for (const change of (yield* files.at({ folderId: "meta" }).collect()).items)
          expect(change).not.toHaveProperty("value.text");

        // A copy of the stream reads the same, because a read does not use stream offsets.
        const changes = (yield* files.at({ folderId: "meta" }).collect()).items;
        yield* files.at({ folderId: "meta-copy" }).create();

        for (const change of [changes[2], changes[1]])
          if (change !== undefined) yield* files.at({ folderId: "meta-copy" }).append([change]);
        expect((yield* store.read("meta-copy", "a")).hash).toBe(two.hash);
      }),
    );
    it.effect("a commit names stored content: a missing or wrong-size blob gets BlobMissing", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        yield* store.create("blobs", "Blobs", "create");
        const bytes = new TextEncoder().encode("never uploaded");
        const hash = yield* sha256(bytes);
        const missing = { hash, size: bytes.length, author: "test", txid: "missing", parent: null };
        expect(yield* Effect.flip(store.commit("blobs", "a", missing))).toBeInstanceOf(BlobMissing);

        const stored = yield* body("stored", "stored");
        expect(
          yield* Effect.flip(store.commit("blobs", "a", { ...stored, size: stored.size + 1 })),
        ).toBeInstanceOf(BlobMissing);
        expect((yield* store.commit("blobs", "a", stored)).version).toBe(1);
      }),
    );
    it.effect("a failing checkpoint save runs once per CHECKPOINT_EVERY writes", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const checkpoints = yield* CheckpointStore;
        yield* store.create("unsaved", "Unsaved", "create");
        let saves = 0;

        const failing = CheckpointStore.of({
          ...checkpoints,
          compareAndSet: () =>
            Effect.suspend(() => {
              saves++;

              return Effect.fail(
                new ProjectionFault({
                  phase: "checkpoint",
                  reason: new StorageFault({
                    operation: "test.injected",
                    message: "row too large",
                    isRetryable: true,
                  }),
                }),
              );
            }),
        });

        const context = yield* Layer.build(Layer.fresh(FolderStoreLive)).pipe(
          Effect.provideService(CheckpointStore, failing),
        );

        const writes = CHECKPOINT_EVERY * 2 + 1;

        yield* Effect.gen(function* () {
          const writer = yield* FolderStore;

          for (let index = 1; index <= writes; index++)
            yield* writer.commit("unsaved", `f${index}`, yield* body(`text ${index}`, `t${index}`));
        }).pipe(Effect.provideContext(context));

        // The first write, write CHECKPOINT_EVERY + 1 and write 2 * CHECKPOINT_EVERY + 1.
        expect(saves).toBe(3);
        expect((yield* store.read("unsaved", `f${writes}`)).version).toBe(writes);
      }),
    );
    it.effect("a checkpoint that lags the tail still gives the tail's heads", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("lag", "Lag", "create");
        const view = folderLog.at({ folderId: "lag" });
        const writes = CHECKPOINT_EVERY + 5;

        for (let index = 1; index <= writes; index++)
          yield* store.commit("lag", `f${index}`, yield* body(`text ${index}`, `t${index}`));
        const saved = yield* Projection.saved(view);
        const tail = (yield* files.at({ folderId: "lag" }).head()).offset;
        expect(saved.offsets.files).not.toBe(tail);
        expect(saved.state.last).toBeLessThan(writes);
        expect((yield* store.read("lag", `f${writes}`)).version).toBe(writes);
        // A repeat of the head's content finds its txid in the tail.
        expect(
          (yield* store.commit("lag", `f${writes}`, yield* body(`text ${writes}`, "same"))).txid,
        ).toBe(`t${writes}`);
        expect((yield* store.commit("lag", "next", yield* body("next", "next"))).version).toBe(
          writes + 1,
        );
      }),
    );
    it.effect("two concurrent writes from one parent both land, and the second is the head", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("race", "Race", "create");
        yield* store.commit("race", "a", yield* body("base", "base"));
        const left = yield* body("left", "left", 1);
        const right = yield* body("right", "right", 1);

        const results = yield* Effect.all(
          [store.commit("race", "a", left), store.commit("race", "a", right)],
          { concurrency: "unbounded" },
        );

        expect(
          Array.sort(
            Array.map(results, (head) => head.version),
            Order.Number,
          ),
        ).toEqual([2, 3]);
        expect(Array.map(results, (head) => head.parent)).toEqual([1, 1]);

        const last = Option.getOrUndefined(Array.findFirst(results, (head) => head.version === 3));

        expect(yield* store.read("race", "a")).toMatchObject({ version: 3, hash: last?.hash });
        expect((yield* files.at({ folderId: "race" }).collect()).items).toHaveLength(3);
      }),
    );
    it.effect("an aborted transaction cannot consume a version", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const files = yield* Files;
        yield* store.create("rollback", "Rollback", "create");
        const one = yield* body("one", "first");
        expect((yield* store.commit("rollback", "a", one)).version).toBe(1);
        const before = (yield* files.at({ folderId: "rollback" }).head()).offset;
        const boundary = yield* StorageOwner;
        yield* Effect.flip(
          boundary.withTransaction(
            store
              .commit("rollback", "b", { ...one, txid: "aborted" })
              .pipe(Effect.andThen(Effect.fail("abort"))),
          ),
        );
        expect((yield* files.at({ folderId: "rollback" }).head()).offset).toBe(before);
        // The aborted txid did not land, so the retry memory does not know it.
        expect((yield* store.commit("rollback", "b", { ...one, txid: "aborted" })).version).toBe(2);

        const append = DurableState.changes(Files, [DurableState.remove("file", "missing")]);

        expect(append[0]).toMatchObject({ headers: { operation: "delete" } });
      }),
    );
  });
}

layer(Layer.merge(Initialise, FolderStoreLive).pipe(Layer.provideMerge(sqliteHost(":memory:"))))(
  "sqlite rows",
  (it) => {
    it.effect("a read of current rows writes nothing", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const sql = yield* SqlClient.SqlClient;

        /** The rows that this connection has written since it opened. */
        const written = Effect.map(
          sql<{ total: number }>`SELECT total_changes() AS total`,
          (rows) => rows[0]?.total,
        );

        yield* store.create("quiet", "Quiet", "create");
        yield* store.commit("quiet", "a", yield* body("one", "first"));
        const behind = yield* written;
        // The first read after a commit applies it to the rows.
        yield* store.read("quiet", "a");
        const current = yield* written;
        expect(current).toBeGreaterThan(behind ?? Infinity);

        yield* store.read("quiet", "a");
        yield* Effect.flip(store.read("quiet", "missing"));
        expect(yield* written).toBe(current);
      }),
    );
    it.effect("a row that does not decode is a storage failure, not a bad request", () =>
      Effect.gen(function* () {
        const store = yield* FolderStore;
        const sql = yield* SqlClient.SqlClient;
        yield* store.create("bad", "Bad", "create");
        yield* store.commit("bad", "a", yield* body("one", "first"));
        yield* store.read("bad", "a");
        yield* sql`UPDATE streamsy_state_rows SET value = '{"path":"a"}' WHERE row_key = 'a'`;

        expect(yield* Effect.flip(store.read("bad", "a"))).toBeInstanceOf(ProjectionFault);
        expect(
          yield* Effect.flip(store.commit("bad", "a", yield* body("two", "second"))),
        ).toBeInstanceOf(ProjectionFault);
      }),
    );
  },
);
