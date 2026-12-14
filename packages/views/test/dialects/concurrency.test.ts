import { describe, expect, it } from "@effect/vitest";
import { Array, Context, Deferred, Effect, Fiber, Layer, Result } from "effect";
import { SqlClient, Statement } from "effect/sql";
import { DurableState } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { dialectClient, sqlDialects } from "../../../storage/test/dialects/support.ts";
import { StorageFault } from "@streamsy/core";
import { postgres } from "../../src/sql/postgres.ts";
import { circuit, group, Results, Shop } from "../circuit/support/shop.ts";
import { fixtureDatabase, hostAt } from "../support/backends.ts";
import { migrateBackend } from "../../src/sql/backend.ts";

const pg = sqlDialects.pg;

const testLock = 23017;

const twoClients = Effect.gen(function* () {
  const url = yield* fixtureDatabase(pg);

  return [
    Context.get(yield* Layer.build(dialectClient(pg, url)), SqlClient.SqlClient),
    Context.get(yield* Layer.build(dialectClient(pg, url)), SqlClient.SqlClient),
  ] as const;
});

// Block already-running statements in real transactions until the test releases them.
const holdGate = Effect.fnUntraced(function* (sql: SqlClient.SqlClient) {
  const locked = yield* Deferred.make<void>();
  const release = yield* Deferred.make<void>();

  const fiber = yield* sql
    .withTransaction(
      sql`SELECT pg_advisory_xact_lock(${testLock}::bigint)`.pipe(
        Effect.andThen(Deferred.succeed(locked, undefined)),
        Effect.andThen(Deferred.await(release)),
      ),
    )
    .pipe(Effect.forkScoped);

  yield* Deferred.await(locked);

  return {
    waitFor: (sessions: number) =>
      Effect.gen(function* () {
        while (true) {
          const [row] = yield* sql<{ count: string }>`SELECT count(*) FROM pg_locks
            WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
              AND classid = 0 AND objid = ${testLock} AND objsubid = 1 AND NOT granted`;

          if (Number(row?.count) === sessions) return;
          yield* Effect.sleep("10 millis");
        }
      }).pipe(Effect.timeout("10 seconds")),
    release: Deferred.succeed(release, undefined).pipe(Effect.andThen(Fiber.join(fiber))),
  };
});

// `when` limits the gate to the rows that match a trigger condition on NEW.
const installGate = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  table: string,
  when?: string,
) {
  yield* sql`CREATE FUNCTION views_test_gate() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN PERFORM pg_advisory_xact_lock(${sql.literal(String(testLock))}); RETURN NEW; END; $$`;
  yield* sql`CREATE TRIGGER gate BEFORE INSERT ON ${sql(table)}
    FOR EACH ROW${sql.literal(when === undefined ? "" : ` WHEN (${when})`)} EXECUTE FUNCTION views_test_gate()`;
});

const seed = (shop: string) =>
  Effect.gen(function* () {
    const input = yield* Shop;
    yield* input.at({ shop }).create();
    yield* input
      .at({ shop })
      .append(
        DurableState.changes(Shop, [
          DurableState.upsert("order", { orderId: "o", customerId: "c", total: 1 }),
        ]),
      );
  });

const twoHosts = Effect.gen(function* () {
  const url = yield* fixtureDatabase(pg);

  return [
    yield* Layer.build(hostAt(pg, group, url)),
    yield* Layer.build(hostAt(pg, group, url)),
  ] as const;
});

describe.skipIf(pg.url === undefined)("Postgres Views concurrency", () => {
  it.live("migrates concurrently from separate pools and records one layout version", () =>
    Effect.gen(function* () {
      const [first, second] = yield* twoClients;
      expect(yield* first.unsafe(pg.tables)).toEqual([]);

      yield* Effect.all([migrateBackend(first), migrateBackend(second)], { concurrency: 2 });
      yield* migrateBackend(first);
      expect(yield* first`SELECT id, version FROM streamsy_view_layout`).toEqual([
        { id: 1, version: 1 },
      ]);
      expect(yield* first.unsafe(pg.tables)).toHaveLength(6);
    }),
  );

  it.live("rejects a newer layout inside the lock before any DDL", () =>
    Effect.gen(function* () {
      const [sql] = yield* twoClients;
      yield* sql`CREATE TABLE streamsy_view_layout (id SMALLINT PRIMARY KEY, version INTEGER NOT NULL)`;
      yield* sql`INSERT INTO streamsy_view_layout (id, version) VALUES (1, 2)`;
      const statements: string[] = [];

      const fault = yield* migrateBackend(sql).pipe(
        Effect.provideService(Statement.CurrentTransformer, (statement) => {
          statements.push(statement.compile()[0]);

          return Effect.succeed(statement);
        }),
        Effect.flip,
      );

      expect(statements[0]).toContain("pg_advisory_xact_lock");
      expect(statements).toEqual(
        expect.arrayContaining([expect.stringContaining("SELECT version")]),
      );
      expect(Array.every(statements, (query) => /^SELECT\b/u.test(query))).toBe(true);
      expect(fault).toBeInstanceOf(StorageFault);
      expect(fault).toMatchObject({
        operation: "views.migrate",
        message: "Unsupported Views layout version 2. Supported version is 1",
        isRetryable: false,
      });
      expect(yield* sql.unsafe(pg.tables)).toEqual([{ name: "streamsy_view_layout" }]);
      expect(yield* sql`SELECT id, version FROM streamsy_view_layout`).toEqual([
        { id: 1, version: 2 },
      ]);
    }),
  );

  it.live("migrates the search path's creation schema and reads its version on rerun", () =>
    Effect.gen(function* () {
      const [sql] = yield* twoClients;
      yield* sql`CREATE SCHEMA views_host`;
      yield* sql.unsafe(postgres.ddl[0]!);
      yield* sql`INSERT INTO public.streamsy_view_layout (id, version) VALUES (1, 2)`;

      const migrate = sql.withTransaction(
        sql`SET LOCAL search_path TO absent_schema, views_host, public`.pipe(
          Effect.andThen(migrateBackend(sql)),
        ),
      );

      yield* migrate;
      yield* migrate;

      expect(yield* sql`SELECT id, version FROM views_host.streamsy_view_layout`).toEqual([
        { id: 1, version: 1 },
      ]);
      expect(yield* sql`SELECT id, version FROM public.streamsy_view_layout`).toEqual([
        { id: 1, version: 2 },
      ]);
      expect(
        yield* sql`SELECT table_name FROM information_schema.tables WHERE table_schema = 'views_host'`,
      ).toHaveLength(postgres.ddl.length);

      yield* sql`UPDATE views_host.streamsy_view_layout SET version = 3`;
      expect(yield* migrate.pipe(Effect.flip)).toMatchObject({
        message: "Unsupported Views layout version 3. Supported version is 1",
        isRetryable: false,
      });
    }),
  );

  it.live("checks an implicitly visible temporary version before the creation schema", () =>
    Effect.gen(function* () {
      const [sql] = yield* twoClients;

      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* sql`CREATE TEMP TABLE streamsy_view_layout (id SMALLINT PRIMARY KEY, version INTEGER NOT NULL) ON COMMIT DROP`;
          yield* sql`INSERT INTO streamsy_view_layout (id, version) VALUES (1, 4)`;
          const fault = yield* migrateBackend(sql).pipe(Effect.flip);

          expect(fault).toMatchObject({
            message: "Unsupported Views layout version 4. Supported version is 1",
            isRetryable: false,
          });
          expect(yield* sql.unsafe(pg.tables)).toEqual([]);
        }),
      );
    }),
  );

  it.live(
    "races two first units, returns a retryable TokenConflict and succeeds on a rerun",
    () =>
      Effect.gen(function* () {
        const [left, right] = yield* twoHosts;
        const sql = Context.get(left, SqlClient.SqlClient);
        yield* migrateBackend(sql);
        yield* seed("a").pipe(Effect.provide(left));
        // Empty before either runner so output creation does not serialize the race.
        yield* Results.use((output) => output.at({ shop: "a", generation: 1 }).create()).pipe(
          Effect.provide(left),
        );
        // A first unit records its owned output before its handler, and a second first unit's
        // insert of the same record waits for the first to commit. Gate that insert, so both
        // units have read the absent checkpoint before either commits.
        yield* installGate(
          sql,
          "streamsy_owner_records",
          `NEW.owner_key LIKE '["streamsy.projection.routed.v1",%'`,
        );
        const gate = yield* holdGate(sql);
        const binding = circuit().at({ shop: "a" });
        const run = Projection.run(binding, { limit: 1 });

        const [first, second] = yield* Effect.all(
          [
            run.pipe(Effect.provide(left), Effect.result),
            run.pipe(Effect.provide(right), Effect.result),
            gate.waitFor(2).pipe(Effect.andThen(gate.release)),
          ],
          { concurrency: 3 },
        );

        const winner = Result.isSuccess(first) ? first : second;
        const loser = Result.isFailure(first) ? first : second;
        expect(winner).toMatchObject({ _tag: "Success", success: { units: 1 } });
        expect(loser).toMatchObject({
          _tag: "Failure",
          failure: {
            phase: "checkpoint",
            // The loser waited for the winner's commit, so it loads the winner's plan hash and
            // its checkpoint compare-and-set finds the winner's token. The MySQL suite races a
            // routed view, which records no owned output first, into the plan hash insert.
            reason: {
              _tag: "TokenConflict",
              message: expect.stringContaining("expected token 0, found 1"),
            },
            isRetryable: true,
          },
        });

        const retry = yield* run.pipe(Effect.provide(Result.isFailure(first) ? left : right));
        expect(retry.units).toBe(0);
        expect(yield* sql`SELECT plan_hash FROM streamsy_view_circuits`).toHaveLength(1);
      }),
    30_000,
  );

  it.live(
    "retires a binding while a neighbour is updating its operator rows",
    () =>
      Effect.gen(function* () {
        const [left, right] = yield* twoHosts;
        const sql = Context.get(left, SqlClient.SqlClient);
        yield* migrateBackend(sql);
        const declaration = circuit();
        const retired = declaration.at({ shop: "a" });
        const neighbour = declaration.at({ shop: "b" });
        yield* Effect.gen(function* () {
          yield* seed("a");
          yield* seed("b");
          yield* Projection.run(retired);
          yield* Projection.run(neighbour);
          const input = yield* Shop;
          const params = { shop: "b" };
          yield* input
            .at(params)
            .append(
              DurableState.changes(Shop, [
                DurableState.upsert("order", { orderId: "o", customerId: "c", total: 2 }),
              ]),
            );
        }).pipe(Effect.provide(left));

        yield* installGate(sql, "streamsy_view_integrals");
        const gate = yield* holdGate(sql);

        const inFlight = yield* Projection.run(neighbour, { limit: 1 }).pipe(
          Effect.provide(right),
          Effect.forkScoped,
        );

        yield* gate.waitFor(1);

        const didRetire = yield* Projection.retire(
          declaration,
          { shop: "a" },
          { generation: 1 },
        ).pipe(Effect.provide(left), Effect.timeout("5 seconds"));

        expect(didRetire.record).toBe("retired");
        yield* gate.release;
        expect((yield* Fiber.join(inFlight)).units).toBe(1);
        expect(yield* sql`SELECT namespace FROM streamsy_view_circuits`).toEqual([
          { namespace: expect.stringContaining('\\"shop\\":\\"b\\"') },
        ]);
      }),
    30_000,
  );
});
