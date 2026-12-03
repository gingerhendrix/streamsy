import { expect, it } from "@effect/vitest";
import { backendFor } from "../support/backends.ts";
import { Cause, Effect, Exit } from "effect";
import { Reactivity } from "effect/reactivity";
import { SqlClient, Statement } from "effect/sql";
import { migrateBackend } from "../../src/sql/backend.ts";

it.live("an unsupported SQL dialect is a defect in backend selection and migration", () =>
  Effect.gen(function* () {
    for (const dialect of ["mssql", "clickhouse"] as const) {
      const sql = yield* SqlClient.make({
        acquirer: Effect.die(new Error("Unsupported dialect acquired a connection")),
        compiler: { ...Statement.makeCompilerSqlite(), dialect },
        driver: dialect,
        spanAttributes: [],
      });

      const exits: readonly Exit.Exit<unknown, unknown>[] = [
        yield* Effect.exit(backendFor(sql)),
        yield* Effect.exit(migrateBackend(sql)),
      ];

      for (const exit of exits) {
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
        expect(Exit.isFailure(exit) && Cause.pretty(exit.cause)).toContain(
          `Unsupported Views SQL dialect ${dialect}; Views supports sqlite, pg and mysql`,
        );
      }
    }
  }).pipe(Effect.provide(Reactivity.layer)),
);
