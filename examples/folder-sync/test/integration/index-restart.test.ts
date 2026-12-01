import { BunServices } from "@effect/platform-bun";
import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Layer, Schedule, Schema } from "effect";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { Files, FolderFrontier } from "../../server/streams.ts";
import { initialiseSearch, search } from "../../server/search-index.ts";
import { filesFrontier } from "../../server/frontier.ts";
import { FileIndex, FileIndexLive } from "../../server/file-index.ts";
import { FolderStore, FolderStoreLive, Initialise } from "../../server/folder-store.ts";
import { sqliteHost } from "../../server/storage.ts";
import { testDirectory } from "../../scripts/test-directory.ts";
import { storedText } from "../content.ts";

class Waiting extends Schema.TaggedError<Waiting, { readonly brand: unique symbol }>()(
  "Waiting",
  {},
) {}

/** The layer drains due marks in its own fiber, after its build returns. */
const until = <A, E, R>(read: Effect.Effect<A, E, R>, ready: (value: A) => boolean) =>
  read.pipe(
    Effect.filterOrFail(ready, () => new Waiting()),
    Effect.retry({
      while: Schema.is(Waiting),
      schedule: Schedule.spaced("10 millis").pipe(Schedule.upTo({ times: 200 })),
    }),
  );

const graph = (filename: string) =>
  Layer.merge(FolderStoreLive, FileIndexLive).pipe(
    Layer.provideMerge(
      Projection.attach(search, { durable: true, triggers: [FolderFrontier] }).pipe(
        Layer.provide(Layer.effectDiscard(initialiseSearch)),
      ),
    ),
    Layer.provideMerge(Initialise),
    Layer.provideMerge(sqliteHost(filename)),
  );

layer(BunServices.layer, { excludeTestServices: true })((it) => {
  it.effect("startup indexes an unread trigger row without another source write", () =>
    Effect.gen(function* () {
      const directory = yield* testDirectory("index-dirty-restart-");
      const storage = sqliteHost(`${directory}/index.sqlite`);
      yield* Effect.scoped(
        Effect.gen(function* () {
          const context = yield* Layer.build(
            Layer.mergeAll(Initialise, FolderStoreLive).pipe(Layer.provideMerge(storage)),
          );

          yield* Effect.gen(function* () {
            // No search runner exists: only the frontier row records the request.
            const store = yield* FolderStore;
            yield* store.create("dirty", "Dirty", "create");
            yield* store.commit("dirty", "a", {
              ...(yield* storedText("dirtyneedle")),
              txid: "dirty",
              author: "test",
              parent: null,
            });
            yield* Projection.run(filesFrontier.at({ folderId: "dirty" }));
          }).pipe(Effect.provideContext(context));
        }),
      );
      yield* Effect.scoped(
        Effect.gen(function* () {
          const context = yield* Layer.build(graph(`${directory}/index.sqlite`));

          const rows = yield* until(
            FileIndex.pipe(Effect.flatMap((index) => index.search("dirtyneedle"))),
            (found) => found.length === 1,
          ).pipe(Effect.provideContext(context));

          expect(rows).toHaveLength(1);
        }),
      );
      // Remove while attachment is stopped, leaving the old search rows behind.
      yield* Effect.scoped(
        Effect.gen(function* () {
          const context = yield* Layer.build(storage);
          yield* Effect.gen(function* () {
            yield* (yield* Files).at({ folderId: "dirty" }).remove();
            yield* Projection.run(filesFrontier.at({ folderId: "dirty" }));
          }).pipe(Effect.provideContext(context));
        }),
      );
      yield* Effect.scoped(
        Effect.gen(function* () {
          const context = yield* Layer.build(graph(`${directory}/index.sqlite`));
          yield* Effect.gen(function* () {
            expect(
              yield* until(
                FileIndex.pipe(Effect.flatMap((index) => index.list())),
                (rows) => rows.length === 0,
              ),
            ).toEqual([]);
            expect(
              (yield* (yield* CheckpointStore).load(search.at({ folderId: "dirty" }))).token,
            ).toBe("0");
          }).pipe(Effect.provideContext(context));
        }),
      );
    }),
  );

  it.effect(
    "index restart resumes source cursors, restores known folders and discovers new ones",
    () =>
      Effect.gen(function* () {
        const directory = yield* testDirectory("index-restart-");

        for (const run of [1, 2, 3])
          yield* Effect.scoped(
            Effect.gen(function* () {
              const context = yield* Layer.build(graph(`${directory}/index.sqlite`));
              yield* Effect.gen(function* () {
                const store = yield* FolderStore;
                const index = yield* FileIndex;

                if (run === 1) yield* store.create("old/folder", "Old", "create");
                yield* store.commit("old/folder", "a", {
                  ...(yield* storedText(`restartneedle ${run}`)),
                  txid: `old-${run}`,
                  author: "test",
                  parent: null,
                });
                yield* store.create(`new/${run}`, "New", `folder-${run}`);
                yield* store.commit(`new/${run}`, "b", {
                  ...(yield* storedText("restartneedle new")),
                  txid: `new-${run}`,
                  author: "test",
                  parent: null,
                });

                const listed = yield* index.list().pipe(
                  Effect.filterOrFail(
                    (rows) =>
                      rows.length === run + 1 &&
                      Array.some(
                        rows,
                        (row) => row.folderId === "old/folder" && row.version === run,
                      ),
                    () => new Waiting(),
                  ),
                  Effect.retry({
                    while: Schema.is(Waiting),
                    schedule: Schedule.spaced("10 millis").pipe(Schedule.upTo({ times: 200 })),
                  }),
                );

                expect(listed).toHaveLength(run + 1);
                expect(yield* index.search("restartneedle")).toHaveLength(run + 1);
              }).pipe(Effect.provideContext(context));
            }),
          );
      }),
  );
});
