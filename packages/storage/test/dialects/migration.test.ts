/* oxlint-disable typescript/no-misused-spread -- StreamRecord is a Schema.Struct plain data record. */
/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
import { describe, expect, test } from "vitest";
import { Array, Context, Effect, Layer, Option, type Scope } from "effect";
import { StreamsyOffset, StreamId } from "@streamsy/core";
import { SqlClient } from "effect/sql";
import { migrate } from "../../src/migrations.ts";
import {
  STORAGE_MIGRATIONS,
  STORAGE_VERSION_TABLE,
  STORAGE_VERSION_TABLE_DDL,
} from "../../src/schema.ts";
import { storageLayer } from "../../src/storage.ts";
import { dialectClient, freshDatabase, sqlDialects, type SqlDialect } from "./support.ts";
import { partsOf } from "../support/owner-parts.ts";

const offsetAt = (n: number) => StreamsyOffset.make(`000000000000000${n}_0000000000000000`);

/** Run `use` against a new database, dropped afterwards. */
const withFreshDatabase = <A, E>(
  dialect: SqlDialect,
  baseUrl: string,
  use: (url: string) => Effect.Effect<A, E, Scope.Scope>,
) =>
  freshDatabase(dialect, baseUrl).pipe(
    Effect.flatMap((url) => Effect.scoped(use(url))),
    Effect.scoped,
  );

const bytes = (text: string) => new TextEncoder().encode(text);

for (const dialect of [sqlDialects.pg, sqlDialects.mysql]) {
  const url = dialect.url;
  describe.skipIf(url === undefined)(`${dialect.name} storage schema`, () => {
    test("migrates a fresh database twice to one row per version and the storage tables", async () => {
      if (url === undefined) return;

      const result = await Effect.runPromise(
        withFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const sql = Context.get(
              yield* Layer.build(dialectClient(dialect, fresh)),
              SqlClient.SqlClient,
            );

            yield* migrate(sql);
            yield* migrate(sql);

            const versions = yield* sql.unsafe<{ readonly version: unknown }>(
              `SELECT version FROM ${STORAGE_VERSION_TABLE} ORDER BY version`,
            );

            const tables = yield* sql.unsafe<{ readonly name: string }>(dialect.tables);

            return {
              versions: Array.map(versions, ({ version }) => Number(version)),
              tables: Array.map(tables, ({ name }) => name),
            };
          }),
        ),
      );

      expect(result).toEqual({
        versions: dialect.name === "mysql" ? [1, 2, 3, 4, 5] : [1, 2, 3, 4],
        tables: [
          "streamsy_messages",
          "streamsy_owner_records",
          "streamsy_producers",
          "streamsy_projection_pending",
          "streamsy_schema",
          "streamsy_streams",
        ],
      });
    });

    test("opening v2 preserves marks and recovers every partially applied MySQL v3 prefix", async () => {
      if (url === undefined) return;

      // MySQL may have committed any subset of the v3 additions before a crash.
      for (const prefix of dialect.name === "mysql" ? [0, 1, 2, 3, 4, 5] : [0]) {
        const result = await Effect.runPromise(
          withFreshDatabase(dialect, url, (fresh) =>
            Effect.gen(function* () {
              const sql = Context.get(
                yield* Layer.build(dialectClient(dialect, fresh)),
                SqlClient.SqlClient,
              );

              yield* sql.unsafe(STORAGE_VERSION_TABLE_DDL[dialect.name]);

              for (const migration of STORAGE_MIGRATIONS.slice(0, 2))
                for (const statement of migration[dialect.name]) yield* sql.unsafe(statement);
              yield* sql`INSERT INTO ${sql(STORAGE_VERSION_TABLE)} (version, applied_at_ms) VALUES (1, 1), (2, 2)`;
              yield* sql`INSERT INTO streamsy_projection_pending (projection, params, seq, attempts, due_at) VALUES ('kept', 'a', 7, 3, 1234567890123)`;

              for (const statement of STORAGE_MIGRATIONS[2]![dialect.name].slice(0, prefix))
                yield* sql.unsafe(statement);

              const opened = yield* Layer.build(
                storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, fresh))),
              );

              const marks = partsOf(opened).marks;
              const row = (yield* marks.read("kept", ["a"])).get("a");
              yield* migrate(Context.get(opened, SqlClient.SqlClient));

              const versions = yield* sql<{
                readonly version: unknown;
              }>`SELECT version FROM ${sql(STORAGE_VERSION_TABLE)} ORDER BY version`;

              return { row, versions: Array.map(versions, ({ version }) => Number(version)) };
            }),
          ),
        );

        expect(result).toEqual({
          row: {
            params: "a",
            seq: 7,
            attempts: 3,
            dueAt: 1234567890123,
            wakeAt: Option.none(),
            stopped: false,
            failure: Option.none(),
          },
          versions: dialect.name === "mysql" ? [1, 2, 3, 4, 5] : [1, 2, 3, 4],
        });
      }
      // MySQL builds six fresh databases here. On a CI runner that takes about 5 s.
    }, 30_000);

    test("adds the trim point to a database with data, also after a partial MySQL run", async () => {
      if (url === undefined) return;
      const last = dialect.name === "mysql" ? 5 : 4;
      const id = StreamId.make("kept");

      // MySQL commits the ALTER by itself, so a crash can leave it without its version row.
      for (const partial of dialect.name === "mysql" ? [false, true] : [false])
        await Effect.runPromise(
          withFreshDatabase(dialect, url, (fresh) =>
            Effect.gen(function* () {
              const sql = Context.get(
                yield* Layer.build(dialectClient(dialect, fresh)),
                SqlClient.SqlClient,
              );

              yield* sql.unsafe(STORAGE_VERSION_TABLE_DDL[dialect.name]);

              for (const [index, migration] of STORAGE_MIGRATIONS.slice(0, last - 1).entries()) {
                for (const statement of migration[dialect.name]) yield* sql.unsafe(statement);
                yield* sql`INSERT INTO ${sql(STORAGE_VERSION_TABLE)} (version, applied_at_ms) VALUES (${index + 1}, 1)`;
              }

              yield* sql`INSERT INTO streamsy_streams ${sql.insert({
                stream_id: id,
                content_type: "text/plain",
                created_at: 5,
                current_offset: offsetAt(2),
                closed: 1,
                soft_deleted: 0,
              })}`;

              for (const n of [1, 2])
                yield* sql`INSERT INTO streamsy_messages ${sql.insert({
                  stream_id: id,
                  msg_offset: offsetAt(n),
                  timestamp: n,
                  data: bytes(`message ${n}`),
                })}`;

              if (partial)
                for (const statement of STORAGE_MIGRATIONS[last - 1]![dialect.name])
                  yield* sql.unsafe(statement);

              const { storage } = partsOf(
                yield* Layer.build(
                  storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, fresh))),
                ),
              );

              const before = Option.getOrThrow(yield* storage.record(id));
              expect(before).toEqual({
                id,
                config: { contentType: "text/plain", createdAt: 5 },
                lifecycle: { closed: true, softDeleted: false },
                currentOffset: offsetAt(2),
              });
              yield* storage.mutate({
                operations: [
                  {
                    _tag: "ReplacePrefix",
                    streamId: id,
                    through: offsetAt(1),
                    expectedCreatedAt: 5,
                    head: [],
                  },
                ],
              });
              expect(yield* storage.record(id)).toEqual(
                Option.some({
                  ...before,
                  horizon: StreamsyOffset.make("0000000000000000_0000000000000001"),
                }),
              );
              expect(
                Array.map(yield* storage.messages(id, {}), ({ data }) =>
                  new TextDecoder().decode(data),
                ),
              ).toEqual(["message 2"]);

              const versions = yield* sql<{
                readonly version: unknown;
              }>`SELECT version FROM ${sql(STORAGE_VERSION_TABLE)} ORDER BY version`;

              expect(Array.map(versions, ({ version }) => Number(version))).toEqual(
                Array.range(1, last),
              );
            }),
          ),
        );
    }, 30_000);

    test("creates, appends and reads through the storage layer", async () => {
      if (url === undefined) return;
      const id = StreamId.make("dialect/stream");
      const first = StreamsyOffset.make("0000000000000001_0000000000000001");
      const second = StreamsyOffset.make("0000000000000002_0000000000000001");

      const result = await Effect.runPromise(
        withFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* Layer.build(
              storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, fresh))),
            );

            const storage = partsOf(context).storage;
            yield* storage.mutate({
              operations: [
                {
                  _tag: "Create",
                  record: {
                    id,
                    config: { contentType: "text/plain", createdAt: 1 },
                    lifecycle: { closed: false, softDeleted: false },
                    currentOffset: first,
                  },
                  initialMessages: [{ offset: first, timestamp: 1, data: bytes("one") }],
                },
              ],
            });
            const created = Option.getOrThrow(yield* storage.record(id));
            yield* storage.mutate({
              operations: [
                {
                  _tag: "Append",
                  streamId: id,
                  expectedOffset: first,
                  messages: [{ offset: second, timestamp: 2, data: bytes("two") }],
                  patch: { currentOffset: second },
                },
              ],
            });
            const all = yield* storage.messages(id, {});
            const after = yield* storage.messages(id, { after: first, limit: 1 });
            const record = Option.getOrThrow(yield* storage.record(id));

            return {
              created: created.currentOffset,
              current: record.currentOffset,
              all: Array.map(all, ({ offset, data }) => [offset, new TextDecoder().decode(data)]),
              after: Array.map(after, ({ offset }) => offset),
            };
          }),
        ),
      );

      expect(result).toEqual({
        created: first,
        current: second,
        all: [
          [first, "one"],
          [second, "two"],
        ],
        after: [second],
      });
    });
  });
}

const mysql = sqlDialects.mysql;

const mysqlUrl = mysql.url;

describe.skipIf(mysqlUrl === undefined)("mysql storage schema version 4", () => {
  test("recovers after either ALTER committed without the version row", async () => {
    if (mysqlUrl === undefined) return;

    for (const applied of [1, 2]) {
      await Effect.runPromise(
        withFreshDatabase(mysql, mysqlUrl, (fresh) =>
          Effect.gen(function* () {
            const sql = Context.get(
              yield* Layer.build(dialectClient(mysql, fresh)),
              SqlClient.SqlClient,
            );

            yield* sql.unsafe(STORAGE_VERSION_TABLE_DDL.mysql);

            for (const migration of STORAGE_MIGRATIONS.slice(0, 3))
              for (const ddl of migration.mysql) yield* sql.unsafe(ddl);
            yield* sql`INSERT INTO streamsy_schema VALUES (1, 1), (2, 2), (3, 3)`;

            for (const ddl of STORAGE_MIGRATIONS[3]!.mysql.slice(0, applied))
              yield* sql.unsafe(ddl);

            yield* migrate(sql);
            yield* migrate(sql);

            const versions = yield* sql<{
              readonly version: unknown;
            }>`SELECT version FROM streamsy_schema ORDER BY version`;

            expect(Array.map(versions, ({ version }) => Number(version))).toEqual([1, 2, 3, 4, 5]);

            const columns =
              yield* sql`SELECT table_name AS table_name, column_name AS column_name FROM information_schema.columns
 WHERE table_schema = DATABASE() AND column_name IN ('full_key', 'full_params')
 ORDER BY table_name`;

            expect(columns).toEqual([
              { table_name: "streamsy_owner_records", column_name: "full_key" },
              { table_name: "streamsy_projection_pending", column_name: "full_params" },
            ]);
          }),
        ),
      );
    }
  });
});
