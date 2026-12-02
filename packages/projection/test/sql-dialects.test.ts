/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within the fresh database scope. */
/**
 * Checkpoints on the storage owner (`CheckpointStore.layer`) and fused commits on
 * Postgres and MySQL, plus runner concurrency and StateTable on all three SQL dialects.
 * Server dialects use fresh databases and skip when their URL is absent.
 */
import { describe, expect, test } from "vitest";
import {
  Array,
  Context,
  Deferred,
  Effect,
  Layer,
  Option,
  Order,
  Result,
  Schema,
  Tracer,
} from "effect";
import { SqlClient, SqlError } from "effect/sql";
import { StorageFault, StreamId, Streamsy } from "@streamsy/core";
import { Streams, StreamsWriter } from "@streamsy/core/protocol";
import { BunStorage } from "@streamsy/storage/bun";
import { SqlStorage } from "@streamsy/storage";
import type { CheckpointRecord } from "@streamsy/projection/checkpoint";
import { CheckpointStore, Commit, Projection, ProjectionWakeup } from "@streamsy/projection";
import * as FamilyFixture from "./support/families.ts";
import {
  registerFirstUnitRaces,
  registerSwallowedCleanup,
  registerSwallowedDeadlock,
} from "./support/first-unit-races.ts";
import { registerMysqlLifecycle } from "./support/mysql-lifecycle.ts";
import { registerStateTableDialects } from "./support/state-table-dialects.ts";
import { initialize, input, output, positives, readAll } from "./support/scenarios.ts";
import {
  forkWaiting,
  freshDatabase,
  sqlDialects,
  withRepeatableRead,
  type ClientOptions,
  type SqlDialect,
} from "../../storage/test/dialects/support.ts";
import {
  currentRecords,
  currentStorage,
  failCheckpointWrites,
  withRecords,
} from "./support/owner-parts.ts";

const dialects: ReadonlyArray<SqlDialect> = [sqlDialects.pg, sqlDialects.mysql];

const TIMEOUT_MS = 60_000;

const SAVES = 8;

const key = (id: string) => ({ id, generation: 1, params: { tenant: "ä/1" } });

/**
 * A wake key with a 482-digit hex folder id, like the longest artifacts-fs ids. Its
 * checkpoint key has 551 characters, and two suffixes share the first 545.
 */
const folder = (suffix: string) => ({
  id: "files-wake",
  generation: 1,
  params: { folderId: `${"6461696c792f".repeat(40)}${suffix}` },
});

const record = (state: string): CheckpointRecord => ({
  identity: { inputs: {} },
  inputs: {},
  adapters: {},
  state,
});

/** Run `use` on a fresh database of `dialect`. */
const onFreshDatabase = <A, E>(
  dialect: SqlDialect,
  baseUrl: string,
  use: (url: string) => Effect.Effect<A, E, import("effect").Scope.Scope>,
) =>
  Effect.runPromise(
    freshDatabase(dialect, baseUrl).pipe(
      Effect.flatMap((url) => use(url).pipe(Effect.scoped)),
      Effect.scoped,
    ),
  );

/** Checkpoints on the storage owner, over one pool. */
const checkpoints = (dialect: SqlDialect, url: string) =>
  CheckpointStore.layer.pipe(
    Layer.provideMerge(SqlStorage.layerProtocol({ client: dialect.client(url) })),
  );

class RoutedResult extends Streamsy.json<RoutedResult>()(
  "SqlDialect/RoutedResult",
  "routed/:shard/g/:generation",
  { params: { shard: Schema.String, generation: Schema.FiniteFromString }, schema: Schema.Finite },
) {}

/** Projection checkpoints and transactions joined to storage, as one host process over its own pool. */
const host = (dialect: SqlDialect, url: string, options?: ClientOptions) =>
  Layer.build(
    FamilyFixture.withFamilies(
      CheckpointStore.layer.pipe(
        Layer.provideMerge(SqlStorage.layerProtocol({ client: dialect.client(url, options) })),
      ),
      RoutedResult,
    ),
  );

const routed = (id: string) =>
  Projection.process({
    id,
    inputs: { input },
    outputs: {
      result: Projection.perGeneration(RoutedResult, "generation", { routeBy: ["shard"] }),
    },
    commit: Commit.transaction,
    process: ({ input: batch }, _unit, { outputs: { result } }) =>
      Effect.gen(function* () {
        if (!Array.isReadonlyArrayNonEmpty(batch.items)) return;
        yield* Streams.append(yield* result.open({ shard: id }), batch.items);
      }),
  });

const count = (sql: SqlClient.SqlClient) =>
  sql<{ readonly n: unknown }>`SELECT COUNT(*) AS n FROM seen`.pipe(
    Effect.map((rows) => Number(rows[0]?.n)),
  );

/** The statements that ran inside a `sql.transaction` span, one list for each transaction. */
const recordTransactions = () => {
  const spans: globalThis.Array<Tracer.NativeSpan> = [];

  const tracer = Tracer.make({
    span: (options) => {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);

      return span;
    },
  });

  const transactions = () => {
    const grouped = new Map<Tracer.AnySpan, globalThis.Array<string>>();

    for (const span of spans) {
      if (!span.attributes.has("db.query.text")) continue;
      let outer: Tracer.AnySpan | undefined;

      for (let parent = span.parent; Option.isSome(parent);) {
        const value: Tracer.AnySpan = parent.value;

        if (!(value instanceof Tracer.NativeSpan)) break;

        if (value.name === "sql.transaction") outer = value;
        parent = value.parent;
      }

      if (outer === undefined) continue;
      const statements = grouped.get(outer) ?? [];
      statements.push(String(span.attributes.get("db.query.text")));
      grouped.set(outer, statements);
    }

    return [...grouped.values()];
  };

  return { tracer, transactions };
};

const CHECKPOINT_READ =
  /^SELECT owner_value FROM streamsy_owner_records WHERE owner_key = \S+( FOR UPDATE)?$/u;

for (const dialect of dialects) {
  const url = dialect.url;
  describe.skipIf(url === undefined)(`${dialect.name} projection SQL`, () => {
    test(
      "a fused commit reads its checkpoint once in the transaction, and locks only a found row",
      async () => {
        if (url === undefined) return;
        const { tracer, transactions } = recordTransactions();

        await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* host(dialect, fresh);

            yield* Effect.gen(function* () {
              yield* initialize;
              // The first unit finds no checkpoint. The second finds the one the first wrote.
              yield* Projection.run(positives).pipe(Effect.withTracer(tracer));
              yield* Streams.append(input, [5]);
              yield* Projection.run(positives).pipe(Effect.withTracer(tracer));
            }).pipe(Effect.provide(context));
          }),
        );

        const reads = Array.map(transactions(), (statements) =>
          Array.map(
            Array.filter(statements, (statement) => CHECKPOINT_READ.test(statement)),
            (statement) => (statement.endsWith(" FOR UPDATE") ? "locking" : "plain"),
          ),
        );

        // An absent row cannot be locked. A locking read of it can take a MySQL gap lock.
        expect(reads).toEqual([["plain"], ["plain", "locking"]]);
      },
      TIMEOUT_MS,
    );

    test(
      "routed forget marks the routes and retire cleans them up",
      async () => {
        if (url === undefined) return;
        await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* host(dialect, fresh);

            yield* Effect.gen(function* () {
              const spec = routed("lifecycle");
              const binding = spec.singleton;
              const store = yield* CheckpointStore;
              const target = yield* RoutedResult;
              const params = { shard: spec.id, generation: 1 };
              const id = RoutedResult.at(params).id;
              yield* Projection.forget(binding);
              expect((yield* store.load(binding)).token).toBe("0");

              yield* initialize;
              yield* Projection.run(binding);
              expect(yield* store.routes!.state(binding, "result", id)).toBe("live");

              yield* Projection.forget(binding);
              expect((yield* store.load(binding)).token).toBe("0");
              expect(yield* store.routes!.state(binding, "result", id)).toBe("forgotten");
              expect(yield* Projection.retire(spec, { generation: 1, streams: "close" })).toEqual({
                record: "retired",
                streams: [{ output: "result", id, result: "closed" }],
              });
              expect((yield* target.at(params).head()).closed).toBe(true);
              expect(yield* Projection.retire(spec, { generation: 1 })).toEqual({
                record: "already-retired",
                streams: [{ output: "result", id, result: "removed" }],
              });
              expect(yield* target.at(params).head().pipe(Effect.flip)).toMatchObject({
                _tag: "StreamNotFound",
              });
              expect(yield* store.routes!.list(binding)).toEqual([]);
            }).pipe(Effect.provide(context));
          }),
        );
      },
      TIMEOUT_MS,
    );

    test(
      "the checkpoint store reads, writes, overwrites and removes",
      async () => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* Layer.build(checkpoints(dialect, fresh));
            // A second build finds the schema migrated and creates nothing.
            yield* Layer.build(checkpoints(dialect, fresh));
            const store = Context.get(context, CheckpointStore);
            const sql = Context.get(context, SqlClient.SqlClient);
            const absent = yield* store.load(key("upper"));
            const first = yield* store.compareAndSet(key("upper"), "0", record("one"));
            const second = yield* store.compareAndSet(key("upper"), first, record("two"));
            // The key column compares bytes, so a key that differs only in case is another row.
            yield* store.compareAndSet(key("UPPER"), "0", record("other"));
            const loaded = yield* store.load(key("upper"));

            const stale = yield* store
              .compareAndSet(key("upper"), first, record("stale"))
              .pipe(Effect.result);

            const rows = yield* sql<{
              readonly owner_key: string;
              readonly owner_value: string;
            }>`SELECT owner_key, owner_value FROM streamsy_owner_records`;

            yield* store.remove(key("upper"));
            // Removing an absent key is ignored.
            yield* store.remove(key("upper"));

            return {
              absent: absent.token,
              tokens: [first, second],
              loaded: [loaded.token, Option.map(loaded.record, ({ state }) => state)],
              stale: Result.isFailure(stale) ? stale.failure.reason._tag : "applied",
              rows: rows.length,
              json: Array.every(rows, ({ owner_value }) => owner_value.startsWith("{")),
              removed: (yield* store.load(key("upper"))).token,
              other: Option.map((yield* store.load(key("UPPER"))).record, ({ state }) => state),
            };
          }),
        );

        expect(result).toEqual({
          absent: "0",
          tokens: ["1", "2"],
          loaded: ["2", Option.some("two")],
          stale: "TokenConflict",
          rows: 2,
          json: true,
          removed: "0",
          other: Option.some("other"),
        });
      },
      TIMEOUT_MS,
    );

    test(
      "long checkpoint keys stay distinct and both bindings can be listed",
      async () => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const store = Context.get(
              yield* Layer.build(checkpoints(dialect, fresh)),
              CheckpointStore,
            );

            const first = yield* store.compareAndSet(folder("01"), "0", record("one"));
            yield* store.compareAndSet(folder("01"), first, record("two"));
            yield* store.compareAndSet(folder("02"), "0", record("other"));

            const saved = (suffix: string) =>
              Effect.map(store.load(folder(suffix)), (loaded) => [
                loaded.token,
                Option.map(loaded.record, (found) => found.state),
              ]);

            const bindings = yield* Projection.bindings({
              id: folder("01").id,
              params: { folderId: Schema.String },
            }).pipe(Effect.provideService(CheckpointStore, store));

            return { saved: [yield* saved("01"), yield* saved("02")], bindings };
          }),
        );

        expect(result.saved).toEqual([
          ["2", Option.some("two")],
          ["1", Option.some("other")],
        ]);

        expect(result.bindings).toHaveLength(2);
        expect(result.bindings).toEqual(
          expect.arrayContaining([folder("01").params, folder("02").params]),
        );
      },
      TIMEOUT_MS,
    );

    test(
      "concurrent saves of one key from two pools have one winner",
      async () => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            // Two separate layer builds, so the saves race across two pools.
            const first = Context.get(
              yield* Layer.build(checkpoints(dialect, fresh)),
              CheckpointStore,
            );

            const second = Context.get(
              yield* Layer.build(checkpoints(dialect, fresh)),
              CheckpointStore,
            );

            const stores = [first, second];

            /** SAVES saves of `id` from `ifToken`, alternating pools, all at once. */
            const race = (id: string, ifToken: string) =>
              Effect.all(
                Array.makeBy(SAVES, (index) =>
                  stores[index % 2]!.compareAndSet(key(id), ifToken, record(`save-${index}`)).pipe(
                    Effect.map((token) => ({ index, outcome: `saved ${token}` })),
                    Effect.catchTag("ProjectionFault", (fault) =>
                      Effect.succeed({ index, outcome: fault.reason._tag }),
                    ),
                  ),
                ),
                { concurrency: "unbounded" },
              ).pipe(
                Effect.flatMap((outcomes) =>
                  Effect.map(first.load(key(id)), (loaded) => {
                    const winners = Array.filter(outcomes, ({ outcome }) =>
                      outcome.startsWith("saved"),
                    );

                    return {
                      outcomes: Array.sort(
                        Array.map(outcomes, ({ outcome }) => outcome),
                        Order.String,
                      ),
                      // The stored record is the winner's, not a later loser's.
                      stored:
                        winners.length === 1 &&
                        Option.getOrUndefined(loaded.record)?.state === `save-${winners[0]!.index}`,
                      token: loaded.token,
                    };
                  }),
                ),
              );

            yield* first.compareAndSet(key("existing"), "0", record("seed"));

            return { existing: yield* race("existing", "1"), absent: yield* race("absent", "0") };
          }),
        );

        const conflicts = Array.replicate("TokenConflict", SAVES - 1);
        expect(result).toEqual({
          existing: {
            outcomes: Array.sort(["saved 2", ...conflicts], Order.String),
            stored: true,
            token: "2",
          },
          absent: {
            outcomes: Array.sort(["saved 1", ...conflicts], Order.String),
            stored: true,
            token: "1",
          },
        });
      },
      TIMEOUT_MS,
    );

    test(
      "checkpoint keys that differ only by a trailing space are different rows",
      async () => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* Layer.build(checkpoints(dialect, fresh));
            const sql = Context.get(context, SqlClient.SqlClient);

            // Encoded keys end in "]", so the column is checked directly.
            for (const owner_key of ["x", "x "])
              yield* sql`INSERT INTO streamsy_owner_records ${sql.insert({
                owner_key,
                owner_value: "{}",
              })}`;

            const rows = yield* sql<{
              readonly owner_key: string;
            }>`SELECT owner_key FROM streamsy_owner_records WHERE owner_key = ${"x"}`;

            return Array.map(rows, ({ owner_key }) => owner_key);
          }),
        );

        expect(result).toEqual(["x"]);
      },
      TIMEOUT_MS,
    );

    test(
      "a fused commit writes the app row, the output append and the checkpoint together",
      async () => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const context = yield* host(dialect, fresh);

            return yield* Effect.gen(function* () {
              const sql = yield* SqlClient.SqlClient;
              yield* sql`CREATE TABLE seen (item INTEGER NOT NULL)`;
              yield* initialize;

              const projection = Projection.process({
                commit: Commit.transaction,
                id: "fused",
                inputs: { input },
                process: (batch) =>
                  Effect.gen(function* () {
                    for (const item of batch.input.items)
                      yield* sql`INSERT INTO seen ${sql.insert({ item })}`;
                    const kept = Array.filter(batch.input.items, (item) => item > 0);

                    if (Array.isReadonlyArrayNonEmpty(kept)) yield* Streams.append(output, kept);
                  }),
              }).singleton;

              const owner = yield* CheckpointStore;

              const failed = yield* Projection.run(projection).pipe(
                failCheckpointWrites("storage", "forced"),
                Effect.result,
              );

              const afterFailure = {
                failed: Result.isFailure(failed),
                seen: yield* count(sql),
                output: yield* readAll(output),
                token: (yield* owner.load(Projection.key(projection))).token,
              };

              const run = yield* Projection.run(projection);

              return {
                afterFailure,
                status: run.status,
                seen: yield* count(sql),
                output: yield* readAll(output),
                token: (yield* owner.load(Projection.key(projection))).token,
              };
            }).pipe(Effect.provide(context));
          }),
        );

        expect(result).toEqual({
          afterFailure: { failed: true, seen: 0, output: [], token: "0" },
          status: "caught-up",
          seen: 3,
          output: [1, 3],
          token: "1",
        });
      },
      TIMEOUT_MS,
    );

    test.each(dialect.name === "mysql" ? ["default", "REPEATABLE READ"] : ["default"])(
      "a fused commit appends to its output after another pool appended to it (%s)",
      async (isolation) => {
        if (url === undefined) return;

        const result = await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            // Build one host first, so the second finds the schema migrated.
            const context = yield* host(dialect, fresh, { maxConnections: 1 });
            const other = yield* host(dialect, fresh, { maxConnections: 1 });
            const otherWriter = Context.get(other, StreamsWriter);

            return yield* Effect.gen(function* () {
              const sql = yield* SqlClient.SqlClient;
              yield* sql`CREATE TABLE seen (item INTEGER NOT NULL)`;
              yield* initialize;

              const appendFromOtherHost = yield* forkWaiting(
                FamilyFixture.provideWriter(otherWriter)(Streams.append(output, [100])),
              );

              let interleaved = false;

              const projection = Projection.process({
                commit: Commit.transaction,
                id: "fused-race",
                inputs: { input },
                process: (batch) =>
                  Effect.gen(function* () {
                    // Read before the other process appends to the output.
                    yield* count(sql);

                    if (!interleaved) {
                      interleaved = true;
                      // Another process appends to the output after that read.
                      yield* appendFromOtherHost;
                    }

                    for (const item of batch.input.items)
                      yield* sql`INSERT INTO seen ${sql.insert({ item })}`;
                    const kept = Array.filter(batch.input.items, (item) => item > 0);

                    if (Array.isReadonlyArrayNonEmpty(kept)) yield* Streams.append(output, kept);
                  }),
              }).singleton;

              const fused = Projection.run(projection);

              const outcome = yield* (
                isolation === "REPEATABLE READ" ? withRepeatableRead(sql, fused) : fused
              ).pipe(Effect.result);

              const run = Result.match(outcome, {
                onSuccess: ({ status }) => status,
                onFailure: (error) => `failed:${String(error)}`,
              });

              const storage = yield* currentStorage;
              const id = StreamId.make(output.id);
              const messages = yield* storage.messages(id, {});
              const offsets = Array.map(messages, ({ offset }) => offset);
              const tail = Option.map(yield* storage.record(id), (stored) => stored.currentOffset);

              return {
                run,
                seen: yield* count(sql),
                output: yield* readAll(output),
                ordered: Array.every(
                  offsets,
                  (offset, index) => index === 0 || offsets[index - 1]! < offset,
                ),
                tail: Option.getOrUndefined(tail) === offsets.at(-1),
              };
            }).pipe(Effect.provide(context));
          }),
        );

        expect(result).toEqual({
          run: "caught-up",
          seen: 3,
          output: [100, 1, 3],
          ordered: true,
          tail: true,
        });
      },
      TIMEOUT_MS,
    );
  });
}

test.skipIf(sqlDialects.pg.url === undefined)(
  "Postgres absent routed forget preserves a checkpoint committed after listing routes",
  async () => {
    const dialect = sqlDialects.pg;

    if (dialect.url === undefined) return;

    await onFreshDatabase(dialect, dialect.url, (fresh) =>
      Effect.gen(function* () {
        const context = yield* host(dialect, fresh);
        const other = yield* host(dialect, fresh);
        const store = Context.get(context, CheckpointStore);
        const routes = store.routes!;
        const binding = routed("forget-race").singleton;

        const commitFromOtherPool = Projection.run(binding).pipe(
          Effect.provide(other),
          Effect.orDie,
        );

        yield* Effect.gen(function* () {
          yield* initialize;
          const records = yield* currentRecords;
          let interleaved = false;

          // Commit.transaction lists the routes through the owner's records; commit the
          // binding from the other pool once that listing returns.
          const afterRouteListing = withRecords({
            ...records,
            list: (prefix) =>
              records.list(prefix).pipe(
                Effect.tap(() => {
                  if (interleaved || !prefix.startsWith('["streamsy.projection.routed.v1"'))
                    return Effect.void;
                  interleaved = true;

                  return commitFromOtherPool;
                }),
              ),
          });

          expect(
            yield* Projection.forget(binding).pipe(afterRouteListing, Effect.flip),
          ).toMatchObject({
            phase: "checkpoint",
            reason: { _tag: "TokenConflict" },
            isRetryable: true,
          });
          expect((yield* store.load(binding)).token).toBe("1");
          const id = RoutedResult.at({ shard: binding.id, generation: 1 }).id;
          expect(yield* routes.state(binding, "result", id)).toBe("live");
        }).pipe(Effect.provide(context));
      }),
    );
  },
  TIMEOUT_MS,
);

class ConcurrentSource extends Streamsy.json<ConcurrentSource>()(
  "SqlConcurrency/Source",
  "concurrent/:id",
  {
    params: { id: Schema.String },
    schema: Schema.Finite,
  },
) {}

/** One runner over the same client and transaction owner as its input and outputs. */
const concurrentHost = <A, E, R>(
  base: Layer.Layer<A | StreamsWriter | import("@streamsy/core/protocol").StreamsReader, E, R>,
) =>
  FamilyFixture.withFamilies(
    Layer.mergeAll(CheckpointStore.layer, Projection.Registry.layer).pipe(Layer.provideMerge(base)),
    ConcurrentSource,
  );

const concurrentUnits = (overlap: boolean) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`CREATE TABLE concurrent_seen (id VARCHAR(10) PRIMARY KEY)`;
    yield* Streams.create(output);
    const both = yield* Deferred.make<void>();
    let active = 0;
    let maximum = 0;

    const declaration = Projection.process({
      id: "concurrent-units",
      params: { id: Schema.String },
      inputs: { source: ConcurrentSource },
      commit: Commit.transaction,
      process: (_batch, unit) =>
        Effect.gen(function* () {
          const txSql = yield* SqlClient.SqlClient;
          active += 1;
          maximum = Math.max(maximum, active);

          if (active === 2) yield* Deferred.succeed(both, undefined);
          // Parallel dialects must meet at the latch. Serial drivers yield while holding their permit.
          yield* overlap ? Deferred.await(both) : Effect.sleep("20 millis");
          yield* txSql`INSERT INTO concurrent_seen ${txSql.insert({ id: unit.params.id })}`;
          yield* Streams.append(output, [Number(unit.params.id)]);
          active -= 1;
        }),
    });

    const wakeup = yield* ProjectionWakeup.attach(declaration, { concurrency: 2 });
    const source = yield* ConcurrentSource;

    for (const id of ["1", "2"]) {
      yield* source.at({ id }).create();
      yield* source.at({ id }).append([1]);
    }

    expect(yield* wakeup.run).toEqual({ more: false });
    const rows = yield* sql<{ id: string }>`SELECT id FROM concurrent_seen ORDER BY id`;
    expect(Array.map(rows, ({ id }) => id)).toEqual(["1", "2"]);
    expect(Array.sort([...(yield* readAll(output))], Order.Number)).toEqual([1, 2]);
    expect(maximum).toBe(overlap ? 2 : 1);
    const store = yield* CheckpointStore;

    for (const id of ["1", "2"]) {
      expect((yield* store.load(Projection.key(declaration.at({ id })))).token).toBe("1");
    }

    expect(yield* (yield* Projection.Registry).failed(declaration)).toEqual([]);
  });

test(
  "SQLite concurrent transaction bindings serialize their handler bodies and both commit",
  () =>
    Effect.runPromise(
      concurrentUnits(false).pipe(
        Effect.provide(
          concurrentHost(BunStorage.layerProtocol({ client: { filename: ":memory:" } })),
        ),
        Effect.scoped,
      ),
    ),
  TIMEOUT_MS,
);

for (const dialect of dialects) {
  const url = dialect.url;
  describe.skipIf(url === undefined)(`${dialect.name} parallel bindings`, () => {
    for (const pool of [10, 1]) {
      test(
        `transaction bindings both commit with pool size ${pool}`,
        async () => {
          if (url === undefined) return;
          await onFreshDatabase(dialect, url, (fresh) =>
            concurrentUnits(pool > 1).pipe(
              Effect.provide(
                concurrentHost(
                  SqlStorage.layerProtocol({
                    client: dialect.client(fresh, { maxConnections: pool }),
                  }),
                ),
              ),
            ),
          );
        },
        TIMEOUT_MS,
      );
    }

    test(
      "opposite stream lock orders back off the aborted binding and both eventually commit",
      async () => {
        if (url === undefined) return;
        await onFreshDatabase(dialect, url, (fresh) =>
          Effect.gen(function* () {
            const left = FamilyFixture.json("lock-left", { schema: Schema.Finite });
            const right = FamilyFixture.json("lock-right", { schema: Schema.Finite });
            yield* Streams.create(left);
            yield* Streams.create(right);
            const bothLocked = yield* Deferred.make<void>();
            let locked = 0;
            const deadlocks: boolean[] = [];
            const attempts = new Map<string, number>();

            const declaration = Projection.process({
              id: "deadlock-units",
              params: { id: Schema.String },
              inputs: { source: ConcurrentSource },
              commit: Commit.transaction,
              process: (_batch, unit) =>
                Effect.gen(function* () {
                  const attempt = (attempts.get(unit.params.id) ?? 0) + 1;
                  attempts.set(unit.params.id, attempt);
                  const streams = unit.params.id === "1" ? [left, right] : [right, left];
                  yield* Streams.append(streams[0]!, [Number(unit.params.id)]);

                  if (attempt === 1) {
                    locked += 1;

                    if (locked === 2) yield* Deferred.succeed(bothLocked, undefined);
                    yield* Deferred.await(bothLocked);
                  }

                  yield* Streams.append(streams[1]!, [Number(unit.params.id)]).pipe(
                    Effect.tapError((fault) =>
                      Effect.sync(() => {
                        deadlocks.push(
                          Schema.is(StorageFault)(fault) &&
                            SqlError.isSqlError(fault.cause) &&
                            Schema.is(SqlError.DeadlockError)(fault.cause.reason),
                        );
                      }),
                    ),
                  );
                }),
            });

            const wakeup = yield* ProjectionWakeup.attach(declaration, { concurrency: 2 });
            const source = yield* ConcurrentSource;

            for (const id of ["1", "2"]) {
              yield* source.at({ id }).create();
              yield* source.at({ id }).append([1]);
            }

            yield* wakeup.run;
            const registry = yield* Projection.Registry;
            const failed = yield* registry.failed(declaration);
            expect(deadlocks).toEqual([true]);
            expect(failed).toHaveLength(1);
            expect(failed[0]).toMatchObject({ attempts: 1, stopped: false });
            expect(Option.isSome(failed[0]!.dueAt)).toBe(true);
            // Direct handler appends expose a retryable StorageFault, which has no ProjectionFault reason.
            expect(Option.getOrThrow(failed[0]!.failure).reason).toEqual(Option.none());
            // Let the binding's recorded backoff elapse; the successful peer must not rerun.
            yield* Effect.sleep("1100 millis");
            yield* wakeup.run;
            expect(yield* registry.failed(declaration)).toEqual([]);
            expect(Array.sort([...attempts.values()], Order.Number)).toEqual([1, 2]);

            for (const stream of [left, right]) {
              expect(Array.sort([...(yield* readAll(stream))], Order.Number)).toEqual([1, 2]);
            }

            const store = yield* CheckpointStore;

            for (const id of ["1", "2"]) {
              expect((yield* store.load(Projection.key(declaration.at({ id })))).token).toBe("1");
            }
          }).pipe(
            Effect.provide(
              concurrentHost(SqlStorage.layerProtocol({ client: dialect.client(fresh) })),
            ),
          ),
        );
      },
      TIMEOUT_MS,
    );
  });
}

registerMysqlLifecycle();

registerFirstUnitRaces();

registerSwallowedCleanup();

registerSwallowedDeadlock();

registerStateTableDialects();
