import { PgClient } from "@effect/sql-pg";
import { Array, Effect, Redacted, Schema } from "effect";
import type { CdcConfig, PgRow, Table } from "./options.ts";
import { quoteIdentifier } from "./options.ts";
import { PostgresUnavailable } from "./errors.ts";
import type { ExportedSnapshot } from "./replication.ts";

export const copySnapshot = Effect.fn("Cdc.copySnapshot")(function* <E, R>(
  config: CdcConfig,
  snapshot: ExportedSnapshot,
  tables: ReadonlyArray<Table>,
  page: (table: Table, rows: ReadonlyArray<PgRow>) => Effect.Effect<void, E, R>,
) {
  const work = Effect.gen(function* () {
    const sql = yield* PgClient.PgClient;
    const connection = yield* sql.reserve;

    const execute = (query: string, params: ReadonlyArray<unknown> = []) =>
      connection
        .executeUnprepared(query, params, undefined)
        .pipe(Effect.mapError((cause) => new PostgresUnavailable({ cause })));

    yield* execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    yield* Effect.addFinalizer(() => execute("ROLLBACK").pipe(Effect.ignore));
    // Snapshot names come from the server, but still quote them as SQL string literals.
    yield* execute(`SET TRANSACTION SNAPSHOT '${snapshot.name.replaceAll("'", "''")}'`);

    for (const table of tables) {
      let cursor: unknown = undefined;

      for (;;) {
        const key = quoteIdentifier(table.key);

        const rows = yield* execute(
          `SELECT * FROM ${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)} ${cursor === undefined ? "" : `WHERE ${key} > $2`} ORDER BY ${key} LIMIT $1`,
          cursor === undefined ? [config.pageSize ?? 1000] : [config.pageSize ?? 1000, cursor],
        ).pipe(
          Effect.flatMap(
            Schema.decodeUnknownEffect(Schema.Array(Schema.Record(Schema.String, Schema.Unknown))),
          ),
          Effect.mapError((cause) => new PostgresUnavailable({ cause })),
        );

        if (!Array.isReadonlyArrayNonEmpty(rows)) break;
        yield* page(table, rows);
        cursor = Array.lastNonEmpty(rows)[table.key];
      }
    }

    yield* execute("COMMIT");
  });

  yield* Effect.scoped(work).pipe(
    // oxlint-disable-next-line effecttsgo/strict-effect-provide -- Imported unchanged; the snapshot copy owns its SQL pool.
    Effect.provide(PgClient.layer({ url: Redacted.make(config.url) })),
  );
});
