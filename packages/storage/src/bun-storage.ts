import type { SqlClient } from "effect/sql";
import type { StorageFault, StorageOwner, Streamsy } from "@streamsy/core";
import { Protocol } from "@streamsy/core/protocol";
import * as BunFileSystem from "@effect/platform-bun/BunFileSystem";
import * as BunPath from "@effect/platform-bun/BunPath";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Database } from "bun:sqlite";
import { Effect, Layer } from "effect";
import { sharedSqlClientLayer } from "./boundary.ts";
import * as SqliteFile from "./sqlite-file.ts";
import {
  hostOver,
  ownedClient,
  protocolOver,
  storageLayer as sqlLayer,
  type SqlStorageOptions,
} from "./storage.ts";
import { transactionRetryPolicy } from "./transaction-retry.ts";

interface BunStorageOptions extends SqlStorageOptions {
  readonly client: Parameters<typeof SqliteClient.make>[0];
}

/** Options for `layer` and `layerProtocol`. */
export interface Options extends BunStorageOptions, Protocol.ProtocolOptions {}

/** Raw `bun:sqlite` opens for the shared SQLite file step. */
const bunDriver: SqliteFile.SqliteFileDriver = {
  read: (filename, use) =>
    Effect.acquireUseRelease(
      SqliteFile.normalizeSqliteDefect(
        Effect.sync(() => new Database(filename, { readonly: true })),
      ),
      (database) =>
        SqliteFile.normalizeSqliteDefect(
          Effect.sync(() => use({ all: (sql) => database.query(sql).all() })),
        ),
      (database) => Effect.sync(() => database.close(false)),
    ),
  run: (filename, mode, statements) =>
    Effect.acquireUseRelease(
      SqliteFile.normalizeSqliteDefect(Effect.sync(() => new Database(filename, mode))),
      (database) =>
        SqliteFile.normalizeSqliteDefect(
          Effect.sync(() => {
            for (const statement of statements) database.run(statement);
          }),
        ),
      (database) => Effect.sync(() => database.close(false)),
    ),
};

const BunPlatform = Layer.mergeAll(BunFileSystem.layer, BunPath.layer);

/** Official Bun SQLite owner and its client, over one shared SqlClient/Reactivity graph. */
const storageLayer = (options: BunStorageOptions) => {
  const retryPolicy = transactionRetryPolicy(options);

  const preparesJournal =
    options.client.filename !== ":memory:" &&
    options.client.readonly !== true &&
    options.client.disableWAL !== true;

  const clientLayer = Layer.effectContext(
    sharedSqlClientLayer(
      SqliteFile.normalizeSqliteDefect(
        SqliteClient.make({
          busyTimeout: 0,
          ...options.client,
          disableWAL: preparesJournal ? true : options.client.disableWAL,
        }),
      ),
    ),
  );

  return Layer.unwrap(
    SqliteFile.prepare(bunDriver, options.client, retryPolicy).pipe(
      Effect.as(ownedClient(sqlLayer(options), clientLayer)),
    ),
  ).pipe(Layer.provide(BunPlatform));
};

/** Complete persistent protocol Layer for an HttpRouter application. */
export const layerProtocol = (options: Options) => protocolOver(storageLayer(options), options);

/** Bun SQLite host for a group: its streams, the owner and the client. */
export const layer = <const Keys extends ReadonlyArray<Streamsy.Any>>(
  group: Streamsy.Group<Keys>,
  options: Options,
): Layer.Layer<
  Streamsy.Host<Streamsy.Group<Keys>> | StorageOwner | SqlClient.SqlClient,
  StorageFault
> => hostOver(storageLayer(options), options, group);
