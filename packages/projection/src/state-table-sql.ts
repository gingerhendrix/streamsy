import { Array, Effect, Option } from "effect";
import type { SqlClient } from "effect/sql";
import { numberIntegers } from "@streamsy/core/internal";
import { ProjectionFault, UnsupportedComposition } from "./fault.ts";
import type { Head, Store, StoredRow } from "./state-table-store.ts";

/**
 * InnoDB limits an index key to 3072 bytes, and utf8mb4 reserves 4 bytes for each
 * character. The row key holds a stream id of at most 512 characters (storage's limit),
 * so the collection and the row key share the other 256 characters.
 */
export const MYSQL_COLLECTION_LENGTH = 64;

export const MYSQL_ROW_KEY_LENGTH = 192;

// `utf8mb4_0900_bin` compares bytes and does not pad, like SQLite's BINARY and Postgres "C".
const MYSQL_TEXT_KEY = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin";

const unsupported = () =>
  Effect.fail(
    new ProjectionFault({
      phase: "load",
      reason: new UnsupportedComposition({
        message: "Unsupported SQL dialect; StateTable supports sqlite, pg and mysql",
      }),
    }),
  );

/** Create both tables. The SQLite DDL is unchanged since StateTable was added. */
export const createTables = (sql: SqlClient.SqlClient) =>
  sql.onDialectOrElse({
    sqlite: () =>
      Effect.gen(function* () {
        yield* sql`CREATE TABLE IF NOT EXISTS streamsy_state_heads (
    stream_id TEXT PRIMARY KEY,
    applied_offset TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    snapshot_open INTEGER NOT NULL DEFAULT 0
  ) WITHOUT ROWID`;
        yield* sql`CREATE TABLE IF NOT EXISTS streamsy_state_rows (
    stream_id TEXT NOT NULL,
    collection TEXT NOT NULL,
    row_key TEXT NOT NULL,
    value TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (stream_id, collection, row_key)
  ) WITHOUT ROWID`;
      }),
    pg: () =>
      Effect.gen(function* () {
        yield* sql`CREATE TABLE IF NOT EXISTS streamsy_state_heads (
    stream_id TEXT COLLATE "C" PRIMARY KEY,
    applied_offset TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    snapshot_open INTEGER NOT NULL DEFAULT 0
  )`;
        yield* sql`CREATE TABLE IF NOT EXISTS streamsy_state_rows (
    stream_id TEXT COLLATE "C" NOT NULL,
    collection TEXT COLLATE "C" NOT NULL,
    row_key TEXT COLLATE "C" NOT NULL,
    value TEXT NOT NULL,
    epoch INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (stream_id, collection, row_key)
  )`;
      }),
    mysql: () =>
      Effect.gen(function* () {
        yield* sql.unsafe(`CREATE TABLE IF NOT EXISTS streamsy_state_heads (
    stream_id VARCHAR(512) ${MYSQL_TEXT_KEY} PRIMARY KEY,
    applied_offset TEXT NOT NULL,
    epoch INT NOT NULL DEFAULT 0,
    snapshot_open INT NOT NULL DEFAULT 0
  ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`);
        yield* sql.unsafe(`CREATE TABLE IF NOT EXISTS streamsy_state_rows (
    stream_id VARCHAR(512) ${MYSQL_TEXT_KEY} NOT NULL,
    collection VARCHAR(${MYSQL_COLLECTION_LENGTH}) ${MYSQL_TEXT_KEY} NOT NULL,
    row_key VARCHAR(${MYSQL_ROW_KEY_LENGTH}) ${MYSQL_TEXT_KEY} NOT NULL,
    value LONGTEXT NOT NULL,
    epoch INT NOT NULL DEFAULT 0,
    PRIMARY KEY (stream_id, collection, row_key)
  ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`);
      }),
    orElse: unsupported,
  });

/**
 * Lock the head row on server dialects, so that concurrent units apply one gap in turn
 * and the second sees the first's head. SQLite already has one writer.
 */
const lockHead = (sql: SqlClient.SqlClient) =>
  sql.onDialectOrElse({ sqlite: () => sql``, orElse: () => sql`FOR UPDATE` });

const saveHead = (sql: SqlClient.SqlClient, id: string, state: Head) => {
  const values = sql`(stream_id, applied_offset, epoch, snapshot_open)
    VALUES (${id}, ${state.applied_offset}, ${state.epoch}, ${state.snapshot_open})`;

  return sql.onDialectOrElse({
    mysql: () => sql`INSERT INTO streamsy_state_heads ${values}
    ON DUPLICATE KEY UPDATE applied_offset = VALUES(applied_offset),
      epoch = VALUES(epoch), snapshot_open = VALUES(snapshot_open)`,
    orElse: () => sql`INSERT INTO streamsy_state_heads ${values}
    ON CONFLICT (stream_id) DO UPDATE SET applied_offset = excluded.applied_offset,
      epoch = excluded.epoch, snapshot_open = excluded.snapshot_open`,
  });
};

const upsertRow = (sql: SqlClient.SqlClient, id: string, row: StoredRow, epoch: number) => {
  const values = sql`(stream_id, collection, row_key, value, epoch)
    VALUES (${id}, ${row.collection}, ${row.key}, ${row.value}, ${epoch})`;

  return sql.onDialectOrElse({
    mysql: () => sql`INSERT INTO streamsy_state_rows ${values}
    ON DUPLICATE KEY UPDATE value = VALUES(value), epoch = VALUES(epoch)`,
    orElse: () => sql`INSERT INTO streamsy_state_rows ${values}
    ON CONFLICT (stream_id, collection, row_key) DO UPDATE SET value = excluded.value, epoch = excluded.epoch`,
  });
};

const tooLong = (column: string, value: string, limit: number) => {
  // MySQL VARCHAR counts code points, which is what the spread yields.
  // oxlint-disable-next-line typescript/no-misused-spread -- code points are the intended unit
  const length = [...value].length;

  return length > limit
    ? Option.some(`StateTable ${column} has ${length} characters; the MySQL limit is ${limit}`)
    : Option.none();
};

const hasNul = (column: string, value: string) =>
  value.includes("\u0000")
    ? Option.some(`StateTable ${column} contains a NUL character, which Postgres text cannot store`)
    : Option.none();

/**
 * Why the table cannot store a row of `collection` under `key`, if it cannot. MySQL
 * keys are bounded, and Postgres text rejects NUL. SQLite stores every string.
 */
const unstorable = (
  sql: SqlClient.SqlClient,
  collection: string,
  key: string,
): Option.Option<string> =>
  sql.onDialectOrElse({
    mysql: () =>
      Option.orElse(tooLong("collection", collection, MYSQL_COLLECTION_LENGTH), () =>
        tooLong("row_key", key, MYSQL_ROW_KEY_LENGTH),
      ),
    pg: () => Option.orElse(hasNul("collection", collection), () => hasNul("row_key", key)),
    orElse: () => Option.none(),
  });

/**
 * The store over the storage owner's SQL client. Statements are unchanged per dialect.
 * Each statement reads integers as numbers, whatever `SafeIntegers` the app sets for its
 * own queries. The guard wraps only these statements, never the handler that calls them.
 */
export const sqlStore = (sql: SqlClient.SqlClient): Store => ({
  // Statements outside the owner's transaction would outlive a rolled-back unit.
  writer: (id) =>
    Effect.flatMap(Effect.serviceOption(sql.transactionService), (transaction) =>
      Option.isSome(transaction)
        ? Effect.void
        : Effect.fail(
            new ProjectionFault({
              phase: "handler",
              reason: new UnsupportedComposition({
                message: `The rows of ${id} have no open transaction on the storage owner's SQL client. Write them inside the storage owner's transaction.`,
              }),
            }),
          ),
    ),
  head: (id, locked) =>
    Effect.map(
      sql<Head>`SELECT applied_offset, epoch, snapshot_open FROM streamsy_state_heads WHERE stream_id = ${id} ${locked ? lockHead(sql) : sql``}`,
      Array.head,
    ).pipe(numberIntegers),
  saveHead: (id, head) => Effect.asVoid(saveHead(sql, id, head)).pipe(numberIntegers),
  deleteHead: (id) =>
    Effect.asVoid(sql`DELETE FROM streamsy_state_heads WHERE stream_id = ${id}`).pipe(
      numberIntegers,
    ),
  clearRows: (id) =>
    Effect.asVoid(sql`DELETE FROM streamsy_state_rows WHERE stream_id = ${id}`).pipe(
      numberIntegers,
    ),
  deleteBefore: (id, epoch) =>
    Effect.asVoid(
      sql`DELETE FROM streamsy_state_rows WHERE stream_id = ${id} AND epoch < ${epoch}`,
    ).pipe(numberIntegers),
  upsertRow: (id, row, epoch) => Effect.asVoid(upsertRow(sql, id, row, epoch)).pipe(numberIntegers),
  deleteRow: (id, collection, key) =>
    Effect.asVoid(sql`DELETE FROM streamsy_state_rows WHERE stream_id = ${id}
            AND collection = ${collection} AND row_key = ${key}`).pipe(numberIntegers),
  value: (id, collection, key) =>
    Effect.map(
      sql<{
        readonly value: string;
      }>`SELECT value FROM streamsy_state_rows WHERE stream_id = ${id} AND collection = ${collection} AND row_key = ${key}`,
      (rows) => Option.map(Array.head(rows), (row) => row.value),
    ).pipe(numberIntegers),
  values: Effect.fn("StateTable.storedValues")(function* (id, collection, keys) {
    const values = new Map<string, string>();

    // A 50-key chunk binds 52 parameters, below Durable Objects' limit of 100 per query.
    for (const chunk of Array.chunksOf(keys, 50)) {
      const found = yield* sql<{
        readonly row_key: string;
        readonly value: string;
      }>`SELECT row_key, value FROM streamsy_state_rows WHERE stream_id = ${id} AND collection = ${collection} AND ${sql.in("row_key", chunk)}`;

      for (const row of found) values.set(row.row_key, row.value);
    }

    return values;
  }, numberIntegers),
  list: (id, collection, options) =>
    sql<{
      readonly row_key: string;
      readonly value: string;
    }>`SELECT row_key, value FROM streamsy_state_rows
        WHERE stream_id = ${id} AND collection = ${collection}
        ${options.after === undefined ? sql`` : sql`AND row_key > ${options.after}`}
        ORDER BY row_key ${options.limit === undefined ? sql`` : sql`LIMIT ${options.limit}`}`.pipe(
      numberIntegers,
    ),
  unstorable: (collection, key) => unstorable(sql, collection, key),
});
