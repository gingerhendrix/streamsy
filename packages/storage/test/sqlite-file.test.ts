/* oxlint-disable effecttsgo/async-function, effecttsgo/strict-effect-provide -- Each Bun test is an Effect entry point. */
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import { expect, test } from "vitest";
import { Cause, Effect, Exit, FileSystem, Layer, Option, Path } from "effect";
import { SqlError } from "effect/sql";
import { BunStorage } from "@streamsy/storage/bun";
import { normalizeSqliteDefect } from "../src/sqlite-file.ts";

const Platform = Layer.mergeAll(BunFileSystem.layer, BunPath.layer);

/** Run `body` with a fresh temp folder that is removed afterwards. */
const inTempFolder = <A, E>(
  body: (
    folder: string,
    fs: FileSystem.FileSystem,
    path: Path.Path,
  ) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>,
) =>
  Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const folder = yield* fs.makeTempDirectoryScoped({ prefix: "streamsy-sqlite-file-" });

        return yield* body(folder, fs, path);
      }),
    ).pipe(Effect.provide(Platform)),
  );

const open = (client: {
  readonly filename: string;
  readonly readonly?: boolean;
  readonly create?: boolean;
}) => Effect.scoped(Layer.build(BunStorage.layerProtocol({ client }))).pipe(Effect.exit);

const failure = (exit: Exit.Exit<unknown, unknown>) => {
  if (Exit.isSuccess(exit)) throw new Error("Expected the SQLite open to fail");

  return Option.getOrThrow(Cause.findErrorOption(exit.cause));
};

test("a new file in a missing folder creates the folder", async () => {
  await inTempFolder((folder, fs, path) =>
    Effect.gen(function* () {
      const filename = path.join(folder, "x", "y", "db.sqlite");
      const exit = yield* open({ filename });
      expect(Exit.isSuccess(exit)).toBe(true);
      expect(yield* fs.exists(path.join(folder, "x", "y"))).toBe(true);
      expect(yield* fs.exists(filename)).toBe(true);
    }),
  );
});

test("a read-only or no-create open does not create the folder", async () => {
  await inTempFolder((folder, fs, path) =>
    Effect.gen(function* () {
      const filename = path.join(folder, "x", "y", "db.sqlite");

      for (const mode of [{ readonly: true }, { create: false }]) {
        const exit = yield* open({ filename, ...mode });
        expect(failure(exit)).toMatchObject({
          _tag: "StorageFault",
          operation: "migration.open",
          isRetryable: false,
        });
        expect(yield* fs.exists(path.join(folder, "x"))).toBe(false);
      }
    }),
  );
});

test("a folder that cannot be created fails with a StorageFault", async () => {
  await inTempFolder((folder, fs, path) =>
    Effect.gen(function* () {
      const blocker = path.join(folder, "blocker");
      yield* fs.writeFileString(blocker, "not a folder");
      const exit = yield* open({ filename: path.join(blocker, "db.sqlite") });
      expect(failure(exit)).toMatchObject({
        _tag: "StorageFault",
        operation: "migration.open",
        message: expect.stringContaining("Cannot create the folder"),
        isRetryable: false,
      });
    }),
  );
});

test("a SQLite URI filename fails with a StorageFault and touches no path", async () => {
  await inTempFolder((folder, fs) =>
    Effect.gen(function* () {
      for (const filename of [
        `file:${folder}/db.sqlite`,
        `file:${folder}/db.sqlite?mode=memory&cache=shared`,
      ]) {
        const exit = yield* open({ filename });
        expect(failure(exit)).toMatchObject({
          _tag: "StorageFault",
          operation: "migration.open",
          message: expect.stringContaining("URI filename"),
          isRetryable: false,
        });
        // Before the check, the file step read `file:` as a relative folder name.
        expect(yield* fs.exists(`file:${folder}`)).toBe(false);
        expect(yield* fs.readDirectory(folder)).toEqual([]);
      }
    }),
  );
});

test("a SqlError with no SQLite code fails with a StorageFault", async () => {
  const error = new SqlError.SqlError({
    reason: new SqlError.UnknownError({
      cause: new TypeError("Expected 'filename' to be a string"),
      message: "Failed to open database",
    }),
  });

  const exit = await Effect.runPromiseExit(normalizeSqliteDefect(Effect.fail(error)));

  expect(failure(exit)).toMatchObject({
    _tag: "StorageFault",
    operation: "migration.open",
    message: "Failed to open database",
    isRetryable: false,
    cause: error,
  });
});
