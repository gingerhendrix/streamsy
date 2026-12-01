import { PgClient } from "@effect/sql-pg";
import { Array, Context, Effect, Layer, Option, Record, Schema, String } from "effect";
import { dropSlotStatement } from "./drop-slot.ts";
import { tableName, type Resolved, type Table } from "./options.ts";
import {
  malformedResult,
  postgresFault,
  PublicationMismatch,
  UnsupportedKey,
  type PostgresFault,
} from "./errors.ts";

const Published = Schema.Array(
  Schema.Struct({
    schema: Schema.String,
    name: Schema.String,
    oid: Schema.Int,
    keyTypeOid: Schema.Int,
    identity: Schema.String,
    filtered: Schema.Boolean,
    partial: Schema.Boolean,
    allChanges: Schema.Boolean,
    keys: Schema.Array(Schema.String),
    columns: Schema.Array(Schema.String),
    columnTypes: Schema.Array(Schema.Int),
  }),
);

const Slots = Schema.Array(
  Schema.Struct({
    confirmed: Schema.NullOr(Schema.String),
    active: Schema.Boolean,
    plugin: Schema.String,
    database: Schema.String,
  }),
);

export interface Inspection {
  readonly tables: ReadonlyArray<Table>;
  readonly slot: { readonly confirmed: string | null; readonly active: boolean } | undefined;
}

export class PgAdmin extends Context.Service<
  PgAdmin,
  {
    readonly dropSlot: Effect.Effect<void, PostgresFault>;
    readonly inspect: Effect.Effect<
      Inspection,
      PostgresFault | PublicationMismatch | UnsupportedKey
    >;
  }
>()("@streamsy/postgres-cdc/PgAdmin") {}

const publishedQuery = `SELECT n.nspname AS schema, c.relname AS name, c.oid::int8::float8 AS oid, c.relreplident AS identity,
      p.rowfilter IS NOT NULL AS filtered,
      p.attnames::text[] <> ARRAY(SELECT a.attname::text FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum) AS partial,
      pub.pubinsert AND pub.pubupdate AND pub.pubdelete AND pub.pubtruncate AS "allChanges",
      COALESCE((SELECT a.atttypid::int8::float8 FROM pg_index i
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
      WHERE i.indrelid = c.oid AND i.indisprimary), 0) AS "keyTypeOid",
      ARRAY(SELECT a.attname FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum WHERE i.indrelid = c.oid AND i.indisprimary AND k.ord <= i.indnkeyatts ORDER BY k.ord) AS keys,
      ARRAY(SELECT a.attname::text FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum) AS columns,
      ARRAY(SELECT a.atttypid::int8::float8 FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum) AS "columnTypes"
      FROM pg_publication_tables p JOIN pg_publication pub ON pub.pubname = p.pubname JOIN pg_namespace n ON n.nspname = p.schemaname
      JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename WHERE p.pubname = $1 ORDER BY n.nspname, c.relname`;

const slotQuery =
  "SELECT confirmed_flush_lsn::text AS confirmed, active, plugin, database FROM pg_replication_slots WHERE slot_name = $1";

const sorted = (names: ReadonlyArray<string>) => Array.sort(names, String.Order);

/** Compare the publication with the declaration's tables. */
export const matchTables = (
  resolved: Resolved,
  published: typeof Published.Type,
): Effect.Effect<ReadonlyArray<Table>, PublicationMismatch | UnsupportedKey> =>
  Effect.gen(function* () {
    const declared = Array.map(resolved.tables, tableName);
    const found = Array.map(published, tableName);
    const missing = Array.filter(sorted(declared), (name) => !Array.contains(found, name));
    const extra = Array.filter(sorted(found), (name) => !Array.contains(declared, name));

    if (missing.length > 0 || extra.length > 0)
      return yield* new PublicationMismatch({
        message: `Publication ${resolved.publication} must publish exactly the declared tables. Not published: ${Array.join(missing, ", ") || "none"}. Not declared: ${Array.join(extra, ", ") || "none"}`,
      });

    const tables: Table[] = [];

    for (const row of published) {
      const name = tableName(row);

      if (row.filtered || row.partial || !row.allChanges)
        return yield* new PublicationMismatch({
          message: `Publication ${resolved.publication} must publish complete rows of ${name} and insert, update, delete and truncate, without a row filter`,
        });

      const key = row.keys[0];

      if (
        row.keys.length !== 1 ||
        key === undefined ||
        row.identity === "n" ||
        row.identity === "i"
      )
        return yield* new UnsupportedKey({
          table: name,
          message: `${name} needs exactly one primary-key column and DEFAULT or FULL replica identity`,
        });

      const spec = Option.getOrUndefined(
        Array.findFirst(resolved.tables, (candidate) => tableName(candidate) === name),
      );

      if (spec === undefined)
        return yield* new PublicationMismatch({
          message: `Table ${name} disappeared during inspection`,
        });

      if (spec.map === undefined && spec.keyField !== key)
        return yield* new UnsupportedKey({
          table: name,
          message: `Collection ${spec.collection} uses the key ${spec.keyField}, but the primary key of ${name} is ${key}. Rename the key or add a map`,
        });

      const types = Record.fromEntries(Array.zip(row.columns, row.columnTypes));

      tables.push({ ...spec, key, oid: row.oid, keyTypeOid: row.keyTypeOid, types });
    }

    return tables;
  });

export const adminLayer = (resolved: Resolved) =>
  Layer.effect(
    PgAdmin,
    Effect.gen(function* () {
      const sql = yield* PgClient.PgClient;

      return PgAdmin.of({
        // Drops the old slot before a new snapshot replaces it. `PostgresCdc.dropSlot` is the
        // operator's drop on its own connection.
        dropSlot: sql.unsafe(dropSlotStatement, [resolved.slot]).pipe(
          Effect.asVoid,
          Effect.mapError((cause) => postgresFault("drop-slot", cause)),
          Effect.withSpan("PostgresCdc.replaceSlot"),
        ),
        inspect: Effect.gen(function* () {
          const rows = yield* sql
            .unsafe(publishedQuery, [resolved.publication])
            .pipe(Effect.mapError((cause) => postgresFault("inspect", cause)));

          const published = yield* Schema.decodeUnknownEffect(Published)(rows).pipe(
            Effect.mapError((cause) => malformedResult("inspect", cause)),
          );

          const tables = yield* matchTables(resolved, published);

          const slotRows = yield* sql
            .unsafe(slotQuery, [resolved.slot])
            .pipe(Effect.mapError((cause) => postgresFault("inspect", cause)));

          const slots = yield* Schema.decodeUnknownEffect(Slots)(slotRows).pipe(
            Effect.mapError((cause) => malformedResult("inspect", cause)),
          );

          const slot = slots[0];

          if (slot && slot.plugin !== "pgoutput")
            return yield* new PublicationMismatch({
              message: `Slot ${resolved.slot} uses the output plugin ${slot.plugin}, not pgoutput`,
            });

          return { tables, slot };
        }).pipe(Effect.withSpan("PostgresCdc.inspect")),
      });
    }),
  );
