import { Effect } from "effect";

interface LoadExtensionPrototype {
  enableLoadExtension?: (allow: boolean) => void;
}

/**
 * Lets `@effect/sql-sqlite-node` open a database on Deno.
 *
 * The driver calls `enableLoadExtension(false)` on every open. Deno's
 * `node:sqlite` `DatabaseSync` has no such method, so the open throws. This
 * adds a no-op method when it is missing and leaves a runtime that has it
 * alone. Run it before the first `SqliteClient.make`:
 *
 * ```ts
 * const client = nodeSqliteCompat.pipe(
 *   Effect.andThen(SqliteClient.make({ filename })),
 * );
 * ```
 */
export const nodeSqliteCompat: Effect.Effect<void> = Effect.promise(
  () => import("node:sqlite"),
).pipe(
  Effect.flatMap(({ DatabaseSync }) =>
    Effect.sync(() => {
      const prototype: LoadExtensionPrototype = DatabaseSync.prototype;

      if (prototype.enableLoadExtension === undefined) {
        prototype.enableLoadExtension = () => {};
      }
    }),
  ),
);
