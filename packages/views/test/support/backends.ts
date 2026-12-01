import { SqliteClient } from "@effect/sql-sqlite-bun";
import type { Streamsy } from "@streamsy/core";
import { CheckpointStore, StateTableBackend, Transaction } from "@streamsy/projection";
import { SqlStorage } from "@streamsy/storage";
import { BunStorage } from "@streamsy/storage/bun";
import { Context, Effect, Layer } from "effect";
import { SqlClient, type SqlError } from "effect/sql";
import {
  dialectClient,
  freshDatabase,
  sqlDialects,
  type SqlDialect,
} from "../../../storage/test/dialects/support.ts";
import { View, ViewBackend } from "../../src/index.ts";
import { backendFactoryFor } from "../../src/sql/backend.ts";

export interface SqlFixture {
  readonly name: string;
  readonly server?: SqlDialect;
}

export const sqlite: SqlFixture = { name: "SQLite" };

export const postgres = { name: "Postgres", server: sqlDialects.pg } satisfies SqlFixture;

export const mysql = { name: "MySQL", server: sqlDialects.mysql } satisfies SqlFixture;

export const serverFixtures = [postgres, mysql] as const;

export const fixtureDatabase = (server: SqlDialect) =>
  server.url === undefined
    ? Effect.die(new Error(`Missing test URL for ${server.name}`))
    : freshDatabase(server, server.url);

const fixtureClient = (server: SqlDialect) =>
  Layer.unwrap(Effect.map(fixtureDatabase(server), (url) => dialectClient(server, url)));

export const client = (fixture: SqlFixture): Layer.Layer<SqlClient.SqlClient, SqlError.SqlError> =>
  fixture.server === undefined
    ? SqliteClient.layer({ filename: ":memory:" })
    : fixtureClient(fixture.server);

const commits = Layer.mergeAll(
  CheckpointStore.layer,
  ViewBackend.layerSql,
  Transaction.layer,
  StateTableBackend.layerSql,
);

const sqlHost = <const Keys extends readonly Streamsy.Any[], E>(
  group: Streamsy.Group<Keys>,
  makeClient: SqlStorage.Options<E>["client"],
  readLimit = 200,
) => commits.pipe(Layer.provideMerge(SqlStorage.layer(group, { readLimit, client: makeClient })));

export const hostAt = <const Keys extends readonly Streamsy.Any[]>(
  server: SqlDialect,
  group: Streamsy.Group<Keys>,
  url: string,
  options: { readonly readLimit?: number; readonly maxConnections?: number } = {},
) => sqlHost(group, server.client(url, options), options.readLimit);

export const hostFor = <const Keys extends readonly Streamsy.Any[]>(
  fixture: SqlFixture,
  group: Streamsy.Group<Keys>,
) =>
  fixture.server === undefined
    ? commits.pipe(
        Layer.provideMerge(
          BunStorage.layer(group, { client: { filename: ":memory:" }, readLimit: 200 }),
        ),
      )
    : Layer.unwrap(
        Effect.map(fixtureDatabase(fixture.server), (url) =>
          sqlHost(group, fixture.server!.client(url)),
        ),
      );

export const backendFor = (sql: SqlClient.SqlClient) =>
  Effect.map(backendFactoryFor(sql), (create) => create());

export const createBackend = (fixture: SqlFixture) =>
  Effect.gen(function* () {
    const sql = Context.get(yield* Layer.build(client(fixture)), SqlClient.SqlClient);
    yield* View.migrate(sql);

    return yield* backendFor(sql);
  });
