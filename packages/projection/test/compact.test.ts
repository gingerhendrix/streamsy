/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within the fresh database scope. */
/** A compact of a State stream, seen by its readers, on every SQL dialect and in memory. */
import { describe, expect, test } from "vitest";
import { Effect, Layer, Record } from "effect";
import { SqlStorage } from "@streamsy/storage";
import { CheckpointStore } from "@streamsy/projection";
import {
  freshDatabase,
  sqlDialects,
  type SqlDialect,
} from "../../storage/test/dialects/support.ts";
import { compactScenario, withWorkspace } from "./support/compact.ts";
import { memoryHost } from "./support/memory-host.ts";
import { layerSqlite } from "./support/sqlite.ts";

const TIMEOUT_MS = 240_000;

/** The random part must reach every case, or it proves less than it says. */
const covers = (stats: Readonly<Record<string, number>>) => {
  for (const [name, count] of Record.toEntries(stats)) expect(count, name).toBeGreaterThan(0);
};

for (const [name, host, seeds] of [
  ["memory", memoryHost({ readLimit: 3 }), 25],
  ["SQLite", layerSqlite(3), 60],
] as const)
  test(
    `${name}: every reader of a compacted stream converges`,
    () =>
      Effect.runPromise(
        compactScenario(seeds).pipe(Effect.provide(withWorkspace(host)), Effect.map(covers)),
      ),
    TIMEOUT_MS,
  );

const dialects: ReadonlyArray<SqlDialect> = [sqlDialects.pg, sqlDialects.mysql];

for (const dialect of dialects) {
  const url = dialect.url;

  describe.skipIf(url === undefined)(`${dialect.name} compact`, () => {
    test(
      "every reader of a compacted stream converges",
      async () => {
        if (url === undefined) return;

        const stats = await Effect.runPromise(
          freshDatabase(dialect, url).pipe(
            Effect.flatMap((fresh) =>
              compactScenario(5).pipe(
                Effect.provide(
                  withWorkspace(
                    CheckpointStore.layer.pipe(
                      Layer.provideMerge(
                        SqlStorage.layerProtocol({ client: dialect.client(fresh), readLimit: 3 }),
                      ),
                    ),
                  ),
                ),
              ),
            ),
            Effect.scoped,
          ),
        );

        covers(stats);
      },
      TIMEOUT_MS,
    );
  });
}
