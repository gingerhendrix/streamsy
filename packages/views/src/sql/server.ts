/* oxlint-disable effecttsgo/prefer-schema-over-json -- Persist the same JSON text and property order as SQLite. */
import { StorageFault } from "@streamsy/core";
import { Array as Arr, Effect } from "effect";
import type { SqlClient, SqlError } from "effect/sql";
import type { Backend } from "../backend.ts";
import type { RowKey } from "../ir/contracts.ts";
import { compareRowKeys, encodeRowKey } from "../runtime/key.ts";
import type { Entry, IndexEntry, Query, Store } from "../store.ts";
import { decodeAcc, decodeRow } from "./codecs.ts";
import { dataFault, InvalidKey } from "./data-fault.ts";

const layoutVersion = 1;

const snapshotPrefix = "@snapshot/";

const idLimit = 255;

const prefixLength = 1024;

const encoder = new TextEncoder();

const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

type Bytes = Uint8Array<ArrayBuffer>;

type Migration = Effect.Effect<void, SqlError.SqlError | StorageFault>;

export interface ServerDialect {
  readonly ddl: readonly string[];
  readonly upsert: (keys: readonly string[], updates: readonly string[]) => string;
  readonly arrangementInsertIgnore: string;
  readonly layoutExists: (sql: SqlClient.SqlClient) => Effect.Effect<boolean, SqlError.SqlError>;
  readonly withMigrationLock: (sql: SqlClient.SqlClient, migrate: Migration) => Migration;
}

const digest = (bytes: Bytes) => globalThis.crypto.subtle.digest("SHA-256", bytes);

const hashBytes = (bytes: Bytes) =>
  Effect.promise(() => digest(bytes)).pipe(Effect.map((buffer) => new Uint8Array(buffer)));

const hash = (key: string) => hashBytes(encoder.encode(key));

const idFault = (id: string) => {
  const source = id.startsWith(snapshotPrefix) ? id.slice(snapshotPrefix.length) : id;

  return dataFault({ view: "*", node: source })(
    source,
    new InvalidKey({
      message: `Views identifier for ${JSON.stringify(source)} exceeds ${idLimit} UTF-8 bytes`,
    }),
  );
};

function idBytes(id: string) {
  const bytes = encoder.encode(id);

  return bytes.length > idLimit ? Effect.fail(idFault(id)) : Effect.succeed(bytes);
}

function keyBytes(node: string, key: string, original: RowKey = key) {
  if (!key.isWellFormed())
    return Effect.fail(
      dataFault({ view: "*", node })(
        original,
        new InvalidKey({ message: `Key ${JSON.stringify(original)} contains a lone surrogate` }),
      ),
    );

  return Effect.succeed(encoder.encode(key));
}

const hashKeys = (node: string, keys: readonly string[]) =>
  Effect.forEach(keys, (key) => hashKey(node, key), { concurrency: "unbounded" });

const hashKey = (node: string, key: string) => Effect.flatMap(keyBytes(node, key), hashBytes);

function ordPrefix(sortKey: string, row: Bytes): Bytes {
  // sort_key is ASCII hex. Leave a zero between it and the UTF-8 row key.
  const sort = encoder.encode(sortKey.slice(0, prefixLength));
  const prefix = new Uint8Array(Math.min(prefixLength, sort.length + 1 + row.length));
  prefix.set(sort);

  if (sort.length < prefixLength)
    prefix.set(row.subarray(0, prefixLength - sort.length - 1), sort.length + 1);

  return prefix;
}

interface ArrangementRow {
  readonly row_key: Bytes;
  readonly sort_key: string;
  readonly ord_prefix: Bytes;
}

const sameBytes = (a: Bytes, b: Bytes) =>
  a.length === b.length && a.every((byte, i) => byte === b[i]);

const readLayoutVersion = (sql: SqlClient.SqlClient) =>
  Effect.gen(function* () {
    const [stored] = yield* sql<{
      version: number;
    }>`SELECT version FROM streamsy_view_layout WHERE id = 1`;

    if (stored !== undefined && stored.version > layoutVersion)
      return yield* new StorageFault({
        operation: "views.migrate",
        message: `Unsupported Views layout version ${stored.version}. Supported version is ${layoutVersion}`,
        isRetryable: false,
      });

    return stored?.version;
  });

export const migrateServer = (sql: SqlClient.SqlClient, dialect: ServerDialect): Migration =>
  dialect.withMigrationLock(
    sql,
    Effect.gen(function* () {
      // Reject newer layouts before any DDL, which autocommits on MySQL.
      const stored = (yield* dialect.layoutExists(sql)) ? yield* readLayoutVersion(sql) : undefined;

      for (const statement of dialect.ddl) yield* sql.unsafe(statement);

      if (stored === undefined)
        yield* sql`INSERT INTO streamsy_view_layout (id, version) VALUES (1, ${layoutVersion})`;

      return undefined;
    }),
  );

const arrangementEntry = (arrangement: string, entry: IndexEntry) =>
  Effect.gen(function* () {
    const row_key = yield* keyBytes(arrangement, entry.row_key);

    const [index_hash, row_hash] = yield* Effect.all([hash(entry.index_key), hashBytes(row_key)], {
      concurrency: "unbounded",
    });

    return {
      index_hash,
      ord_prefix: ordPrefix(entry.sort_key, row_key),
      row_hash,
      sort_key: entry.sort_key,
      row_key,
    };
  });

const arrangementEntries = (arrangement: string, entries: Arr.NonEmptyReadonlyArray<IndexEntry>) =>
  Effect.forEach(entries, (entry) => arrangementEntry(arrangement, entry), {
    concurrency: "unbounded",
  });

function storeFor(
  sql: SqlClient.SqlClient,
  namespaceHash: Effect.Effect<Bytes>,
  dialect: ServerDialect,
): Store {
  const integralUpsert = sql.literal(
    dialect.upsert(["ns", "relation", "row_hash"], ["row_key", "value"]),
  );

  const accumulatorUpsert = sql.literal(
    dialect.upsert(["ns", "node", "group_hash"], ["group_key", "value"]),
  );

  const ownerUpsert = sql.literal(
    dialect.upsert(["ns", "relation", "output_hash"], ["output_key", "owner_key"]),
  );

  const arrangementInsertIgnore = sql.literal(dialect.arrangementInsertIgnore);

  const withHashedKeys = (
    relation: string,
    keys: readonly string[],
    run: (ns: Bytes, id: Bytes, hashes: readonly Bytes[]) => Query<void>,
  ) =>
    Effect.gen(function* () {
      if (keys.length === 0) return;

      const ns = yield* namespaceHash;
      const relationId = idBytes(relation);

      for (const batch of Arr.chunksOf(keys, 98)) {
        // Invalid keys already took precedence over an invalid relation id.
        const hashes = yield* hashKeys(relation, batch);
        yield* run(ns, yield* relationId, hashes);
      }
    });

  return {
    rows: (relation) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;

        const rows = yield* sql<{ value: string }>`SELECT value FROM streamsy_view_integrals
          WHERE ns = ${ns} AND relation = ${yield* idBytes(relation)}`;

        return Arr.map(rows, ({ value }) => decodeRow(value));
      }),
    get: (relation, key) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const rowHash = yield* hashKey(relation, key);

        const [row] = yield* sql<{ value: string }>`SELECT value FROM streamsy_view_integrals
          WHERE ns = ${ns} AND relation = ${yield* idBytes(relation)} AND row_hash = ${rowHash}`;

        return row === undefined ? undefined : decodeRow(row.value);
      }),
    getMany: (relation, keys) =>
      Effect.gen(function* () {
        const result = new Map<string, Entry>();

        yield* withHashedKeys(relation, keys, (ns, id, hashes) =>
          Effect.gen(function* () {
            const rows = yield* sql<{ row_key: Bytes; value: string }>`SELECT row_key, value
              FROM streamsy_view_integrals WHERE ns = ${ns} AND relation = ${id}
              AND ${sql.in("row_hash", hashes)}`;

            for (const { row_key, value } of rows)
              result.set(decoder.decode(row_key), decodeRow(value));
          }),
        );

        return result;
      }),
    put: (relation, entries) =>
      Effect.gen(function* () {
        if (entries.length === 0) return;

        const ns = yield* namespaceHash;
        const id = yield* idBytes(relation);

        for (const batch of Arr.chunksOf(entries, 20)) {
          // When the same key appears twice within one insert, keep its final value.
          const keyed = new Map(Arr.map(batch, (entry) => [encodeRowKey(entry.key), entry]));

          const values = yield* Effect.forEach(
            [...keyed],
            ([key, entry]) =>
              Effect.gen(function* () {
                const row_key = yield* keyBytes(relation, key, entry.key);
                const row_hash = yield* hashBytes(row_key);

                return { ns, relation: id, row_hash, row_key, value: JSON.stringify(entry) };
              }),
            { concurrency: "unbounded" },
          );

          if (Arr.isArrayNonEmpty(values))
            yield* sql`INSERT INTO streamsy_view_integrals ${sql.insert(values)} ${integralUpsert}`;
        }
      }),
    remove: (relation, keys) =>
      withHashedKeys(relation, keys, (ns, id, hashes) =>
        sql`DELETE FROM streamsy_view_integrals WHERE ns = ${ns}
          AND relation = ${id} AND ${sql.in("row_hash", hashes)}`.pipe(Effect.asVoid),
      ),
    snapshotMark: (arrangement, key) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const id = yield* idBytes(arrangement);

        const entry = yield* arrangementEntry(arrangement, {
          index_key: "",
          sort_key: "",
          row_key: key,
        });

        yield* sql`INSERT INTO streamsy_view_arrangements
          ${sql.insert({ ns, arrangement: id, ...entry })} ${arrangementInsertIgnore}`;
      }),
    clearIndex: (arrangement) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        yield* sql`DELETE FROM streamsy_view_arrangements WHERE ns = ${ns}
          AND arrangement = ${yield* idBytes(arrangement)}`;
      }),
    indexPut: (arrangement, entries) =>
      Effect.gen(function* () {
        if (entries.length === 0) return;

        const ns = yield* namespaceHash;
        const id = yield* idBytes(arrangement);

        for (const batch of Arr.chunksOf(entries, 14)) {
          const encoded = yield* arrangementEntries(arrangement, batch);

          const values = Arr.map(encoded, (entry) => ({ ns, arrangement: id, ...entry }));
          yield* sql`INSERT INTO streamsy_view_arrangements ${sql.insert(values)}`;
        }
      }),
    indexRemove: (arrangement, entries) =>
      Effect.gen(function* () {
        if (entries.length === 0) return;

        const ns = yield* namespaceHash;
        const id = yield* idBytes(arrangement);

        for (const batch of Arr.chunksOf(entries, 20)) {
          const encoded = yield* arrangementEntries(arrangement, batch);

          const clauses = Arr.map(
            encoded,
            (entry) => sql`(ns = ${ns} AND arrangement = ${id} AND index_hash = ${entry.index_hash}
              AND ord_prefix = ${entry.ord_prefix} AND row_hash = ${entry.row_hash})`,
          );

          yield* sql`DELETE FROM streamsy_view_arrangements WHERE ${sql.or(clauses)}`;
        }
      }),
    lookup: (arrangement, indexKey, limit, reverse = false) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const indexHash = yield* hash(indexKey);

        const base = sql`SELECT row_key, sort_key, ord_prefix FROM streamsy_view_arrangements
          WHERE ns = ${ns} AND arrangement = ${yield* idBytes(arrangement)} AND index_hash = ${indexHash}`;

        const ordered = reverse
          ? sql`${base} ORDER BY ord_prefix DESC`
          : sql`${base} ORDER BY ord_prefix`;

        let rows =
          limit === undefined
            ? yield* sql<ArrangementRow>`${ordered}`
            : yield* sql<ArrangementRow>`${ordered} LIMIT ${limit}`;

        const last = rows.at(-1);

        if (
          limit !== undefined &&
          rows.length === limit &&
          last?.ord_prefix.length === prefixLength
        ) {
          const tied = yield* sql<ArrangementRow>`${base} AND ord_prefix = ${last.ord_prefix}`;
          rows = [
            ...Arr.filter(rows, (row) => !sameBytes(row.ord_prefix, last.ord_prefix)),
            ...tied,
          ];
        }

        const decoded = Arr.map(rows, ({ row_key, sort_key }) => ({
          row_key: decoder.decode(row_key),
          sort_key,
        }));

        decoded.sort((a, b) => {
          const order =
            a.sort_key < b.sort_key
              ? -1
              : a.sort_key > b.sort_key
                ? 1
                : compareRowKeys(a.row_key, b.row_key);

          return reverse ? -order : order;
        });

        return limit === undefined ? decoded : decoded.slice(0, limit);
      }),
    accumulator: (node, groupKey) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const groupHash = yield* hash(groupKey);

        const [row] = yield* sql<{ value: string }>`SELECT value FROM streamsy_view_accumulators
          WHERE ns = ${ns} AND node = ${yield* idBytes(node)} AND group_hash = ${groupHash}`;

        return row === undefined ? undefined : decodeAcc(row.value);
      }),
    accumulatorPut: (node, groupKey, value) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const groupHash = yield* hash(groupKey);
        yield* sql`INSERT INTO streamsy_view_accumulators
          (ns, node, group_hash, group_key, value) VALUES
          (${ns}, ${yield* idBytes(node)}, ${groupHash}, ${groupKey}, ${JSON.stringify(value)}) ${accumulatorUpsert}`;
      }),
    accumulatorRemove: (node, groupKey) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash;
        const groupHash = yield* hash(groupKey);
        yield* sql`DELETE FROM streamsy_view_accumulators
          WHERE ns = ${ns} AND node = ${yield* idBytes(node)} AND group_hash = ${groupHash}`;
      }),
    owners: (relation, keys) =>
      Effect.gen(function* () {
        const result = new Map<string, string>();

        yield* withHashedKeys(relation, keys, (ns, id, hashes) =>
          Effect.gen(function* () {
            const rows = yield* sql<{
              output_key: Bytes;
              owner_key: Bytes;
            }>`SELECT output_key, owner_key
              FROM streamsy_view_key_owners WHERE ns = ${ns} AND relation = ${id}
              AND ${sql.in("output_hash", hashes)}`;

            for (const { output_key, owner_key } of rows)
              result.set(decoder.decode(output_key), decoder.decode(owner_key));
          }),
        );

        return result;
      }),
    ownersPut: (relation, owners) =>
      Effect.gen(function* () {
        if (owners.size === 0) return;

        const ns = yield* namespaceHash;
        const id = yield* idBytes(relation);

        for (const batch of Arr.chunksOf([...owners], 20)) {
          const values = yield* Effect.forEach(
            batch,
            ([key, owner]) =>
              Effect.gen(function* () {
                const output_key = yield* keyBytes(relation, key);
                const owner_key = yield* keyBytes(relation, owner);
                const output_hash = yield* hashBytes(output_key);

                return { ns, relation: id, output_hash, output_key, owner_key };
              }),
            { concurrency: "unbounded" },
          );

          yield* sql`INSERT INTO streamsy_view_key_owners ${sql.insert(values)} ${ownerUpsert}`;
        }
      }),
    ownersRemove: (relation, keys) =>
      withHashedKeys(relation, keys, (ns, id, hashes) =>
        sql`DELETE FROM streamsy_view_key_owners WHERE ns = ${ns}
          AND relation = ${id} AND ${sql.in("output_hash", hashes)}`.pipe(Effect.asVoid),
      ),
  };
}

export function serverBackend(sql: SqlClient.SqlClient, dialect: ServerDialect): Backend {
  // A circuit gets one backend per unit. Share the namespace digest across its
  // guard, normalization and engine work.
  const hashes = new Map<string, Promise<ArrayBuffer>>();

  const namespaceHash = (namespace: string) =>
    Effect.promise(() => {
      const cached = hashes.get(namespace);

      if (cached !== undefined) return cached;
      const pending = digest(encoder.encode(namespace));
      hashes.set(namespace, pending);

      return pending;
    }).pipe(Effect.map((buffer) => new Uint8Array(buffer)));

  return {
    validateSource: (source) => {
      const id = snapshotPrefix + source;

      return encoder.encode(id).length > idLimit ? idFault(id) : undefined;
    },
    store: (namespace) => storeFor(sql, namespaceHash(namespace), dialect),
    circuit: (namespace) => ({
      load: Effect.gen(function* () {
        const ns = yield* namespaceHash(namespace);

        const [row] = yield* sql<{ plan_hash: string }>`SELECT plan_hash FROM streamsy_view_circuits
          WHERE ns = ${ns}`;

        return row?.plan_hash;
      }),
      save: (planHash) =>
        Effect.gen(function* () {
          const ns = yield* namespaceHash(namespace);
          yield* sql`INSERT INTO streamsy_view_circuits (ns, namespace, plan_hash)
            VALUES (${ns}, ${namespace}, ${planHash})`;
        }),
    }),
    clear: (namespace) =>
      Effect.gen(function* () {
        const ns = yield* namespaceHash(namespace);
        yield* sql`DELETE FROM streamsy_view_integrals WHERE ns = ${ns}`;
        yield* sql`DELETE FROM streamsy_view_arrangements WHERE ns = ${ns}`;
        yield* sql`DELETE FROM streamsy_view_accumulators WHERE ns = ${ns}`;
        yield* sql`DELETE FROM streamsy_view_key_owners WHERE ns = ${ns}`;
        yield* sql`DELETE FROM streamsy_view_circuits WHERE ns = ${ns}`;
      }),
    atomic: sql.withTransaction,
  };
}
