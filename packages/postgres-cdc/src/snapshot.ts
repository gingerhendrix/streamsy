import { PgClient } from "@effect/sql-pg";
import { Array, Context, Effect, Layer } from "effect";
import { quoteIdentifier, type PgRow, type Resolved, type Table } from "./options.ts";
import { postgresFault, type PostgresFault } from "./errors.ts";
import type { ExportedSnapshot } from "./replication.ts";

export type Page<E, R> = (
  table: Table,
  rows: Array.NonEmptyReadonlyArray<PgRow>,
) => Effect.Effect<void, E, R>;

/** Copies every table at an exported snapshot, one page of rows at a time. */
export class SnapshotCopy extends Context.Service<
  SnapshotCopy,
  {
    readonly copy: <E, R>(
      snapshot: ExportedSnapshot,
      tables: ReadonlyArray<Table>,
      page: Page<E, R>,
    ) => Effect.Effect<void, PostgresFault | E, R>;
  }
>()("@streamsy/postgres-cdc/SnapshotCopy") {}

export const snapshotLayer = (resolved: Resolved) =>
  Layer.effect(
    SnapshotCopy,
    Effect.gen(function* () {
      const sql = yield* PgClient.PgClient;

      const copy = Effect.fn("PostgresCdc.copySnapshot")(function* <E, R>(
        snapshot: ExportedSnapshot,
        tables: ReadonlyArray<Table>,
        page: Page<E, R>,
      ) {
        const connection = yield* sql.reserve.pipe(
          Effect.mapError((cause) => postgresFault("copy", cause)),
        );

        const execute = (query: string, params: ReadonlyArray<unknown> = []) =>
          connection
            .executeUnprepared(query, params, undefined)
            .pipe(Effect.mapError((cause) => postgresFault("copy", cause)));

        yield* execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        yield* Effect.addFinalizer(() => execute("ROLLBACK").pipe(Effect.ignore));
        // Snapshot names come from the server, but still quote them as SQL string literals.
        yield* execute(`SET TRANSACTION SNAPSHOT '${snapshot.name.replaceAll("'", "''")}'`);

        for (const table of tables) {
          let cursor: unknown = undefined;
          const key = quoteIdentifier(table.key);

          for (;;) {
            const rows: ReadonlyArray<PgRow> = yield* execute(
              `SELECT * FROM ${quoteIdentifier(table.schema)}.${quoteIdentifier(table.name)} ${cursor === undefined ? "" : `WHERE ${key} > $2`} ORDER BY ${key} LIMIT $1`,
              cursor === undefined ? [resolved.pageSize] : [resolved.pageSize, cursor],
            );

            if (!Array.isReadonlyArrayNonEmpty(rows)) break;
            yield* page(table, rows);
            cursor = Array.lastNonEmpty(rows)[table.key];
          }
        }

        yield* execute("COMMIT");
      }, Effect.scoped);

      return SnapshotCopy.of({ copy });
    }),
  );
