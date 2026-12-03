import { Effect } from "effect";
import type { StorageFault } from "@streamsy/core";
import type { SqlClient, SqlError } from "effect/sql";
import type { Backend } from "../backend.ts";
import { mysql as mysqlServer } from "./mysql.ts";
import { postgres } from "./postgres.ts";
import { migrateServer, serverBackend } from "./server.ts";
import { migrate, migrateCircuits, sqliteBackend } from "./sqlite.ts";

// Only a change to the host's SQL layer fixes this, so it is a defect.
const unsupportedDialect = (dialect: string) =>
  Effect.die(
    new Error(`Unsupported Views SQL dialect ${dialect}; Views supports sqlite, pg and mysql`),
  );

const supportedDialect = <A, E>(
  sql: SqlClient.SqlClient,
  sqlite: () => Effect.Effect<A, E>,
  pg: () => Effect.Effect<A, E>,
  mysql: () => Effect.Effect<A, E>,
) =>
  sql.onDialectOrElse({
    sqlite,
    pg,
    mysql,
    mssql: () => unsupportedDialect("mssql"),
    clickhouse: () => unsupportedDialect("clickhouse"),
    orElse: () => unsupportedDialect(sql.driver),
  });

export const backendFactoryFor = (sql: SqlClient.SqlClient): Effect.Effect<() => Backend> =>
  supportedDialect(
    sql,
    () => Effect.succeed(() => sqliteBackend(sql)),
    () => Effect.succeed(() => serverBackend(sql, postgres)),
    () => Effect.succeed(() => serverBackend(sql, mysqlServer)),
  );

export const migrateBackend = (
  sql: SqlClient.SqlClient,
): Effect.Effect<void, SqlError.SqlError | StorageFault> =>
  supportedDialect(
    sql,
    () => migrate(sql).pipe(Effect.andThen(migrateCircuits(sql))),
    () => migrateServer(sql, postgres),
    () => migrateServer(sql, mysqlServer),
  );
