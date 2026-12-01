import { expect, it } from "@effect/vitest";
import { backendFor } from "../support/backends.ts";
import { Effect } from "effect";
import { Reactivity } from "effect/reactivity";
import { SqlClient, Statement } from "effect/sql";
import { ViewFault } from "../../src/index.ts";
import { migrateBackend } from "../../src/sql/backend.ts";

it.live("rejects unsupported SQL dialects in backend selection and migration", () =>
  Effect.gen(function* () {
    for (const dialect of ["mssql", "clickhouse"] as const) {
      const sql = yield* SqlClient.make({
        acquirer: Effect.die(new Error("Unsupported dialect acquired a connection")),
        compiler: { ...Statement.makeCompilerSqlite(), dialect },
        driver: dialect,
        spanAttributes: [],
      });

      for (const fault of [
        yield* backendFor(sql).pipe(Effect.flip),
        yield* migrateBackend(sql).pipe(Effect.flip),
      ]) {
        expect(fault).toBeInstanceOf(ViewFault);
        expect(fault.message).toContain(dialect);
        expect(fault.message).toContain("sqlite, pg and mysql");
      }
    }
  }).pipe(Effect.provide(Reactivity.layer)),
);
