import { StorageFault } from "@streamsy/core";
import type { SqlError } from "effect/sql";
import { Array, Cause, Effect, FileSystem, Option, Path, Result, Schema } from "effect";
import { inspectFormat, newerVersionFault } from "./migrations.ts";
import { isSqliteBusy } from "./sqlite-busy.ts";
import { STORAGE_SCHEMA_VERSION, STORAGE_VERSION_TABLE } from "./schema.ts";
import { retryWithPolicy, type TransactionRetryPolicy } from "./transaction-retry.ts";

/** The open flags of one short-lived SQLite connection. */
export interface SqliteOpenMode {
  readonly readonly: boolean;
  readonly readwrite: boolean;
  readonly create: boolean;
}

/** Read access to a connection that the driver opened read-only. */
export interface SqliteFileReader {
  readonly all: (sql: string) => ReadonlyArray<unknown>;
}

/**
 * The host-specific part of a SQLite file step: raw opens and error classification.
 * Each call opens the file, uses it, and closes it. SQLite errors become a
 * `StorageFault` with `operation: "migration.open"`, retryable when the file is busy.
 */
export interface SqliteFileDriver {
  readonly read: <A>(
    filename: string,
    use: (reader: SqliteFileReader) => A,
  ) => Effect.Effect<A, StorageFault>;
  readonly run: (
    filename: string,
    mode: SqliteOpenMode,
    statements: ReadonlyArray<string>,
  ) => Effect.Effect<void, StorageFault>;
}

/** The client open options that the file step reads. */
export interface SqliteFileOptions {
  readonly filename: string;
  readonly readonly?: boolean | undefined;
  readonly readwrite?: boolean | undefined;
  readonly create?: boolean | undefined;
  readonly disableWAL?: boolean | undefined;
}

const openFault = (message: string) =>
  new StorageFault({ operation: "migration.open", message, isRetryable: false });

const SqliteOpenError = Schema.Struct({
  code: Schema.optional(Schema.String),
  errno: Schema.optional(Schema.Finite),
});

type SqliteOpenError = typeof SqliteOpenError.Type;

const decodeSqliteOpenError = Schema.decodeUnknownOption(SqliteOpenError);

const isSqliteOperationalError = ({ code, errno }: SqliteOpenError): boolean =>
  (code?.startsWith("SQLITE_") ?? false) || errno !== undefined;

/** The fault for a native SQLite error, or none when it carries no SQLite code. */
const classifiedOpenFault =
  (rendered: string) =>
  (error: SqliteOpenError): Option.Option<StorageFault> =>
    isSqliteOperationalError(error)
      ? Option.some(
          new StorageFault({
            operation: "migration.open",
            message: rendered,
            isRetryable: isSqliteBusy(error),
          }),
        )
      : Option.none();

/** A typed SQL error is still a storage fault when its cause carries no SQLite code. */
const sqlErrorFault = (error: SqlError.SqlError): StorageFault =>
  Option.getOrElse(
    decodeSqliteOpenError(error.reason.cause).pipe(
      Option.flatMap(classifiedOpenFault(String(error.reason.cause))),
    ),
    () =>
      new StorageFault({
        operation: "migration.open",
        message: error.message,
        isRetryable: error.isRetryable,
        cause: error,
      }),
  );

/** Turn SQLite open errors, typed or defects, into `StorageFault` with `operation: "migration.open"`. */
export const normalizeSqliteDefect = <A, R>(
  acquisition: Effect.Effect<A, SqlError.SqlError, R>,
): Effect.Effect<A, StorageFault, R> =>
  acquisition.pipe(
    // Classify the native cause of SqlError and direct acquisition defects
    // through the same rule. A defect with no SQLite code stays a defect.
    Effect.mapError(sqlErrorFault),
    Effect.catchCause((cause) =>
      Result.match(Cause.findDefect(cause), {
        onFailure: () => Effect.failCause(cause),
        onSuccess: (defect) =>
          Option.match(
            decodeSqliteOpenError(defect).pipe(Option.flatMap(classifiedOpenFault(String(defect)))),
            {
              onNone: () => Effect.failCause(cause),
              onSome: Effect.fail,
            },
          ),
      }),
    ),
  );

const decodeTableNames = Schema.decodeUnknownSync(
  Schema.Array(Schema.Struct({ name: Schema.String })),
);

const decodeVersions = Schema.decodeUnknownSync(
  Schema.Array(Schema.Struct({ version: Schema.NullOr(Schema.Finite) })),
);

const readFormat = (reader: SqliteFileReader) => {
  const names = new Set(
    Array.map(
      decodeTableNames(reader.all("SELECT name FROM sqlite_master WHERE type='table'")),
      ({ name }) => name,
    ),
  );

  const version = names.has(STORAGE_VERSION_TABLE)
    ? (decodeVersions(reader.all(`SELECT MAX(version) version FROM ${STORAGE_VERSION_TABLE}`)).at(0)
        ?.version ?? 0)
    : 0;

  return { names, version };
};

/** The same format rule as the SQL migration runner, read before the client opens the file. */
const preflight = (
  filename: string,
  driver: SqliteFileDriver,
  retry: TransactionRetryPolicy,
): Effect.Effect<void, StorageFault> =>
  Effect.gen(function* () {
    const state = yield* retryWithPolicy(
      driver.read(filename, readFormat),
      retry,
      (error) => error.isRetryable,
    );

    yield* inspectFormat(state.names);

    if (state.version > STORAGE_SCHEMA_VERSION.sqlite)
      return yield* newerVersionFault(state.version, "sqlite");

    return undefined;
  });

/**
 * Prepare a SQLite file before the client opens it: create the parent folder,
 * refuse a foreign format, check the open mode, and set WAL with busy timeout 0.
 * A read-only or no-create open never creates a folder or a file. A `file:` URI
 * filename fails with a non-retryable `StorageFault`.
 */
export const prepare = (
  driver: SqliteFileDriver,
  options: SqliteFileOptions,
  retry: TransactionRetryPolicy,
): Effect.Effect<void, StorageFault, FileSystem.FileSystem | Path.Path> =>
  Effect.gen(function* () {
    const { filename } = options;

    if (filename === ":memory:") return undefined;

    // The file step reads `filename` as a path. A URI would name a different file.
    if (filename.startsWith("file:"))
      return yield* openFault(
        `SQLite URI filename ${filename} is not supported. Pass a file path or ":memory:".`,
      );

    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const readonly = options.readonly === true;

    const mode: SqliteOpenMode = {
      readonly,
      readwrite: readonly ? false : (options.readwrite ?? true),
      create: readonly ? false : (options.create ?? true),
    };

    if (mode.readwrite && mode.create)
      yield* fs
        .makeDirectory(path.dirname(filename), { recursive: true })
        .pipe(
          Effect.mapError((error) =>
            openFault(`Cannot create the folder for SQLite file ${filename}: ${error.message}`),
          ),
        );

    const exists = yield* fs
      .exists(filename)
      .pipe(
        Effect.mapError((error) =>
          openFault(`Cannot check SQLite file ${filename}: ${error.message}`),
        ),
      );

    if (exists) yield* preflight(filename, driver, retry);

    const retried = (step: Effect.Effect<void, StorageFault>) =>
      retryWithPolicy(step, retry, (error) => error.isRetryable);

    yield* retried(driver.run(filename, mode, []));

    if (!readonly && options.disableWAL !== true)
      yield* retried(
        driver.run(
          filename,
          { readonly: false, readwrite: options.readwrite ?? true, create: options.create ?? true },
          ["PRAGMA busy_timeout=0", "PRAGMA journal_mode=WAL"],
        ),
      );

    return undefined;
  });
