import { PgClient } from "@effect/sql-pg";
import { Array, Context, Effect, Layer, Option, Redacted, Schema, String } from "effect";
import type { CdcConfig, Table } from "./options.ts";
import { tableName } from "./options.ts";
import { PostgresUnavailable, PublicationMismatch, UnsupportedKey } from "./errors.ts";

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

// oxlint-disable-next-line effecttsgo/lazy-effect -- Imported unchanged; each call starts a fresh operation. The service surface is redesigned later.
export class PgAdmin extends Context.Service<
  PgAdmin,
  {
    readonly dropSlot: () => Effect.Effect<void, PostgresUnavailable>;
    readonly inspect: () => Effect.Effect<
      Inspection,
      PostgresUnavailable | PublicationMismatch | UnsupportedKey
    >;
  }
>()("@streamsy/postgres-cdc/PgAdmin") {}

export const adminLayer = (config: CdcConfig) =>
  Layer.effect(
    PgAdmin,
    Effect.gen(function* () {
      const sql = yield* PgClient.PgClient;

      return PgAdmin.of({
        dropSlot: Effect.fn("PgAdmin.dropSlot")(function* () {
          yield* sql
            .unsafe("SELECT pg_drop_replication_slot($1)", [config.slot])
            .pipe(Effect.mapError((cause) => new PostgresUnavailable({ cause })));
        }),
        inspect: Effect.fn("PgAdmin.inspect")(function* () {
          const published = yield* sql
            .unsafe(
              `SELECT n.nspname AS schema, c.relname AS name, c.oid::int8::float8 AS oid, c.relreplident AS identity,
      p.rowfilter IS NOT NULL AS filtered,
      p.attnames::text[] <> ARRAY(SELECT a.attname::text FROM pg_attribute a
        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum) AS partial,
      pub.pubinsert AND pub.pubupdate AND pub.pubdelete AND pub.pubtruncate AS "allChanges",
      COALESCE((SELECT a.atttypid::int8::float8 FROM pg_index i
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
      WHERE i.indrelid = c.oid AND i.indisprimary), 0) AS "keyTypeOid",
      ARRAY(SELECT a.attname FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum, ord)
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum WHERE i.indrelid = c.oid AND i.indisprimary AND k.ord <= i.indnkeyatts ORDER BY k.ord) AS keys
      FROM pg_publication_tables p JOIN pg_publication pub ON pub.pubname = p.pubname JOIN pg_namespace n ON n.nspname = p.schemaname
      JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename WHERE p.pubname = $1 ORDER BY n.nspname, c.relname`,
              [config.publication],
            )
            .pipe(
              Effect.flatMap(Schema.decodeUnknownEffect(Published)),
              Effect.mapError((cause) => new PostgresUnavailable({ cause })),
            );

          const names = Array.sort(Array.map(config.tables, tableName), String.Order);

          if (
            names.length === 0 ||
            new Set(names).size !== names.length ||
            // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- Compares two sorted string arrays by value.
            JSON.stringify(names) !==
              // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- As above.
              JSON.stringify(Array.sort(Array.map(published, tableName), String.Order))
          ) {
            return yield* new PublicationMismatch({
              detail: "Configured tables must exactly match the non-empty publication",
            });
          }

          const tables: Table[] = [];

          for (const row of published) {
            if (row.filtered || row.partial || !row.allChanges)
              return yield* new PublicationMismatch({
                detail:
                  "Publication must include complete rows and all change operations without filters",
              });

            const table = Option.getOrUndefined(
              Array.findFirst(
                config.tables,
                (candidate) => tableName(candidate) === tableName(row),
              ),
            );

            const key = row.keys[0];

            if (
              row.keys.length !== 1 ||
              key === undefined ||
              row.identity === "n" ||
              row.identity === "i"
            )
              return yield* new UnsupportedKey({
                table: tableName(row),
                detail:
                  "Exactly one primary-key column and DEFAULT or FULL replica identity are required",
              });

            if (table === undefined)
              return yield* new PublicationMismatch({
                detail: "Table disappeared during inspection",
              });
            tables.push({
              ...table,
              schema: row.schema,
              name: row.name,
              oid: row.oid,
              key,
              keyTypeOid: row.keyTypeOid,
            });
          }

          const slots = yield* sql
            .unsafe(
              "SELECT confirmed_flush_lsn::text AS confirmed, active, plugin, database FROM pg_replication_slots WHERE slot_name = $1",
              [config.slot],
            )
            .pipe(
              Effect.flatMap(Schema.decodeUnknownEffect(Slots)),
              Effect.mapError((cause) => new PostgresUnavailable({ cause })),
            );

          const slot = slots[0];

          if (slot && slot.plugin !== "pgoutput")
            return yield* new PublicationMismatch({
              detail: "Slot uses a different output plugin",
            });

          return { tables, slot };
        }),
      });
    }),
  ).pipe(Layer.provide(PgClient.layer({ url: Redacted.make(config.url) })));
