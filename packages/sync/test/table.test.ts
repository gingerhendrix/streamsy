import { DurableState, Offset, type StorageOwner } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { CheckpointStore, Projection, StateTable } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import {
  Array,
  Config,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Order,
  Record,
  Scope,
  Stream,
} from "effect";
import { type Row, Table } from "../src/table.ts";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Workspaces } from "./support/schema.ts";
import { startServer } from "./support/server.ts";
import { issue, issueEntry, type Server } from "./support/fixtures.ts";

// Can the server's StateTable be the client's confirmed-row store?
//  A: the real StateTable, on an in-memory SQLite host that owns no stream,
//     reading the server's State stream in-process and over HTTP.
//  B: an in-memory table with the same binding shape and read names.
// Both are checked against DurableState.materialize over the collected stream.

const scope = Scope.makeUnsafe();

let server: Server;

const report: Record<string, object> = {};

beforeAll(() =>
  Effect.runPromise(
    Effect.tap(startServer(scope), (value) =>
      Effect.sync(() => {
        server = value;
      }),
    ),
  ),
);

afterAll(() =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Scope.close(scope, Exit.void);
      const directory = yield* Config.option(Config.String("SYNC_REPORT_DIR"));

      if (Option.isSome(directory))
        yield* Effect.promise(() =>
          Bun.write(`${directory.value}/table-report.json`, JSON.stringify(report, null, 2)),
        );
    }),
  ),
);

type C = typeof Workspaces.collections;

type Entry = DurableState.Entry<C>;

const WorkspaceTable = StateTable.define(Workspaces);

/** A client host: in-memory SQLite that owns no stream, with the table's two SQL tables. */
const sqlHost = Layer.effectDiscard(StateTable.migrate).pipe(
  Layer.provideMerge(CheckpointStore.layer),
  Layer.provideMerge(BunStorage.layerProtocol({ client: { filename: ":memory:" } })),
);

const median = (xs: ReadonlyArray<number>) =>
  Array.sort(xs, Order.Number)[Math.floor(xs.length / 2)]!;

const round = (n: number) => Math.round(n * 100) / 100;

const tick = Effect.yieldNow;

/** Open the real StateTable on a fresh SQL client host, following the Workspaces service in context. */
const openSqlTable = (workspaceId: string) =>
  Effect.gen(function* () {
    const stream = yield* Workspaces;
    const host = yield* Layer.build(Layer.fresh(sqlHost));
    const context = Context.add(host, Workspaces, stream);
    const table = WorkspaceTable.at({ workspaceId });
    const stats = { units: 0 };
    yield* Projection.follow(table).pipe(
      Stream.runForEach(() =>
        Effect.sync(() => {
          stats.units += 1;
        }),
      ),
      Effect.tapCause((cause) => Effect.logError("sql table follower failed", cause)),
      Effect.provideContext(context),
      Effect.forkScoped,
    );

    const inHost = <A, E>(effect: Effect.Effect<A, E, StorageOwner>) =>
      effect.pipe(Effect.provideContext(host), Effect.orDie);

    const offset = () => inHost(table.offset());

    return {
      stats,
      offset,
      until: (target: string) =>
        Effect.gen(function* () {
          while (Offset.compare(yield* offset(), target) < 0) yield* tick;
        }).pipe(Effect.timeout("20 seconds")),
      get: <K extends keyof C>(collection: K, key: string) => inHost(table.get(collection, key)),
      list: <K extends keyof C>(collection: K) => inHost(table.list(collection)),
    };
  });

/** Follow the real State stream into a Table, recording each applied batch. */
const openMemory = (workspaceId: string) =>
  Effect.gen(function* () {
    const state = yield* Workspaces;
    const params = { workspaceId };
    const table = new Table(Workspaces);
    const seen = { units: 0, cleared: 0, changes: 0, caughtUp: false, applyMs: 0 };
    const head = yield* state.at(params).head();

    if (head.offset === ZERO_OFFSET) {
      table.apply([], head.offset);
      seen.caughtUp = true;
      seen.units++;
    }

    yield* state
      .at(params)
      .follow()
      .pipe(
        Stream.runForEach((batch) =>
          Effect.sync(() => {
            const start = performance.now();
            const applied = table.apply(batch.items, batch.offset);
            seen.units++;
            seen.caughtUp ||= batch.upToDate;
            seen.changes += applied.changes.length;

            if (applied.cleared) seen.cleared++;
            seen.applyMs += performance.now() - start;
          }),
        ),
        Effect.forkScoped,
      );

    const until = (target: string) =>
      Effect.gen(function* () {
        while (Offset.compare(table.offset, target) < 0) yield* tick;
      }).pipe(Effect.timeout("20 seconds"));

    return { table, seen, until };
  });

const run = <A, E>(
  effect: Effect.Effect<A, E, Scope.Scope | Workspaces>,
  service: Workspaces["Service"] = server.workspaces,
) => effect.pipe(Effect.provideService(Workspaces, service), Effect.scoped, Effect.runPromise);

const append = (workspaceId: string, entries: ReadonlyArray<Entry>) =>
  Effect.gen(function* () {
    const params = { workspaceId };
    const changes = DurableState.changes(Workspaces, entries);

    if (changes.length === 0) return yield* Effect.die(new Error("Expected State entries"));

    return yield* server.workspaces
      .at(params)
      .append([changes[0]!, ...changes.slice(1)])
      .pipe(Effect.orDie);
  });

/** The rows DurableState.materialize gives for the whole stream, as sorted [collection, key, json] triples. */
const expected = (workspaceId: string) =>
  server.workspaces
    .at({ workspaceId })
    .collect()
    .pipe(
      Effect.orDie,
      Effect.map((collected) => {
        const state = DurableState.materialize(
          DurableState.materialized(Workspaces),
          collected.items,
        );

        return { offset: collected.offset, rows: triples(state.rows) };
      }),
    );

const tableRows = (table: Table) =>
  Array.sort(
    Array.map(table.list(), (row) => `${row.collection}|${row.key}|${canonical(row.value)}`),
    Order.String,
  );

const triples = (rows: Readonly<Record<string, ReadonlyMap<string, Row>>>) =>
  Array.sort(
    Array.flatMap(Record.toEntries(rows), ([type, map]) =>
      Array.map([...map], ([key, value]) => `${type}|${key}|${canonical(value)}`),
    ),
    Order.String,
  );

/** Compare rows with stable field order across the State and SQL codecs. */
const canonical = (value: Row) =>
  JSON.stringify(value, Array.sort(Record.keys(value), Order.String));

const sqlRows = (table: Effect.Success<ReturnType<typeof openSqlTable>>) =>
  Effect.gen(function* () {
    const out: string[] = [];

    for (const type of ["project", "issue", "comment", "frontier"] as const)
      for (const row of (yield* table.list(type)).rows)
        out.push(`${type}|${row.key}|${canonical(row.value)}`);

    return Array.sort(out, Order.String);
  });

// CPU-bound: ten seeded histories through three tables. A loaded machine passes the default 5 s.
test(
  "B1: random histories with reset and snapshot controls agree across SQL table, memory table and materialize",
  { timeout: 30_000 },
  () =>
    run(
      Effect.gen(function* () {
        const results: Array<{ seed: number; items: number; rows: number; cleared: number }> = [];

        for (let seed = 1; seed <= 10; seed++) {
          const workspaceId = `b1-${seed}`;
          yield* server.workspaces.at({ workspaceId }).create().pipe(Effect.orDie);
          let random = seed;

          // Take the high bits: the low bits of this generator repeat with a short period, so
          // `random % n` made some operations, such as removing a comment, never happen.
          const next = (n: number) => {
            random = (Math.imul(random, 1664525) + 1013904223) >>> 0;

            return Math.floor((random / 0x1_0000_0000) * n);
          };

          const sql = yield* openSqlTable(workspaceId);
          const memory = yield* openMemory(workspaceId);
          let items = 0;

          // The same generator as packages/projection/test/state-table.test.ts.
          const groups: Entry[][] = [
            [issueEntry(issue("old", "p1"), "seed")],
            [DurableState.snapshotStart()],
          ];

          for (let i = 0; i < 100; i++) {
            const entries: Entry[] = [];

            for (let j = 0, size = next(7) + 1; j < size; j++) {
              const key = String(next(17));
              const collection = next(2) === 0 ? "issue" : "comment";

              switch (next(12)) {
                case 0:
                  entries.push(DurableState.reset());
                  break;
                case 1:
                  entries.push(DurableState.snapshotStart());
                  break;
                case 2:
                  entries.push(DurableState.snapshotEnd());
                  break;
                case 3:
                  entries.push(DurableState.remove(collection, key));
                  break;
                default:
                  entries.push(
                    collection === "issue"
                      ? DurableState.upsert("issue", {
                          ...issue(key, "p1"),
                          title: String(next(10000)),
                        })
                      : DurableState.upsert("comment", {
                          id: key,
                          issueId: "i",
                          author: "a",
                          body: String(next(10000)),
                          createdAt: "2026-01-01",
                        }),
                  );
              }
            }

            groups.push(entries);
          }

          groups.push([DurableState.snapshotEnd()]);
          let last: string = ZERO_OFFSET;

          for (const [index, group] of groups.entries()) {
            last = (yield* append(workspaceId, group)).offset;
            items += group.length;

            // Check mid-history at a few points, so open snapshots are compared too.
            if (index % 25 === 0) {
              yield* sql.until(last);
              yield* memory.until(last);
              const want = yield* expected(workspaceId);
              expect(yield* sqlRows(sql)).toEqual(want.rows);
              expect(tableRows(memory.table)).toEqual(want.rows);
            }
          }

          yield* sql.until(last);
          yield* memory.until(last);
          const want = yield* expected(workspaceId);
          expect(want.offset).toBe(last);
          expect(yield* sqlRows(sql)).toEqual(want.rows);
          expect(tableRows(memory.table)).toEqual(want.rows);
          expect(memory.table.offset).toBe(yield* sql.offset());
          results.push({ seed, items, rows: want.rows.length, cleared: memory.seen.cleared });
        }

        report["B1"] = results;
      }),
    ),
);

test("B2: a table opened late catches up to the same rows, and an empty stream reports caught up", () =>
  run(
    Effect.gen(function* () {
      yield* server.workspaces.at({ workspaceId: "b2-empty" }).create().pipe(Effect.orDie);
      const empty = yield* openMemory("b2-empty");
      yield* empty.until(ZERO_OFFSET);
      expect(empty.seen.caughtUp).toBe(true);
      expect(empty.seen.units).toBe(1);

      yield* server.workspaces.at({ workspaceId: "b2" }).create().pipe(Effect.orDie);

      for (let i = 0; i < 50; i++) yield* append("b2", [issueEntry(issue(`i${i}`, "p1"), "seed")]);
      yield* append("b2", [DurableState.reset(), issueEntry(issue("kept", "p1"), "seed")]);
      const want = yield* expected("b2");
      const memory = yield* openMemory("b2");
      const sql = yield* openSqlTable("b2");
      yield* memory.until(want.offset);
      yield* sql.until(want.offset);
      expect(tableRows(memory.table)).toEqual(want.rows);
      expect(yield* sqlRows(sql)).toEqual(want.rows);
      expect(memory.seen.caughtUp).toBe(true);
      expect(Array.map(memory.table.list("issue"), (r) => r.key)).toEqual(["kept"]);
      report["B2"] = { catchUpUnitsMemory: memory.seen.units, catchUpUnitsSql: sql.stats.units };
    }),
  ));

for (const size of [1_000, 10_000]) {
  test(`C: cost at ${size} rows`, () =>
    run(
      Effect.gen(function* () {
        const workspaceId = `c-${size}`;
        yield* server.workspaces.at({ workspaceId }).create().pipe(Effect.orDie);

        for (let from = 0; from < size; from += 500) {
          const entries: Entry[] = [];

          for (let i = from; i < Math.min(size, from + 500); i++)
            entries.push(issueEntry(issue(`i${String(i).padStart(6, "0")}`, "p1"), "seed"));
          yield* append(workspaceId, entries);
        }

        const tail = (yield* expected(workspaceId)).offset;

        const m0 = performance.now();
        const memory = yield* openMemory(workspaceId);
        yield* memory.until(tail);
        const memoryCatchUp = performance.now() - m0;

        const s0 = performance.now();
        const sql = yield* openSqlTable(workspaceId);
        yield* sql.until(tail);
        const sqlCatchUp = performance.now() - s0;

        // One append of one row, measured from before the append until each table holds it.
        const memoryMs: number[] = [];
        const sqlMs: number[] = [];

        for (let i = 0; i < 40; i++) {
          const which = i % 2 === 0 ? "memory" : "sql";
          const t0 = performance.now();

          const appended = yield* append(workspaceId, [
            issueEntry({ ...issue(`i${String(i).padStart(6, "0")}`, "p1"), title: `t${i}` }, "w"),
          ]);

          if (which === "memory") {
            yield* memory.until(appended.offset);
            memoryMs.push(performance.now() - t0);
            yield* sql.until(appended.offset);
          } else {
            yield* sql.until(appended.offset);
            sqlMs.push(performance.now() - t0);
            yield* memory.until(appended.offset);
          }
        }

        // Keyed reads.
        const keys = Array.makeBy(1000, (i) => `i${String((i * 7) % size).padStart(6, "0")}`);

        const r0 = performance.now();

        for (const key of keys) memory.table.get("issue", key);
        const memoryRead = (performance.now() - r0) / keys.length;
        const r1 = performance.now();

        for (const key of keys.slice(0, 200)) yield* sql.get("issue", key);
        const sqlRead = (performance.now() - r1) / 200;

        // Enumerate the current rows on each host.
        const l0 = performance.now();
        const snapshot = memory.table.list("issue");
        const memorySnapshot = performance.now() - l0;
        const l1 = performance.now();
        const listed = yield* sql.list("issue");
        const sqlList = performance.now() - l1;
        expect(snapshot.length).toBe(listed.rows.length);

        report[`C-${size}`] = {
          catchUpMs: { memory: round(memoryCatchUp), sql: round(sqlCatchUp) },
          appendToTableMs: { memory: round(median(memoryMs)), sql: round(median(sqlMs)) },
          memoryApplyMsPerUnit: round(memory.seen.applyMs / memory.seen.units),
          getMs: { memory: round(memoryRead * 1000) / 1000, sql: round(sqlRead) },
          allRowsMs: { memory: round(memorySnapshot), sql: round(sqlList) },
          units: { memory: memory.seen.units, sql: sql.stats.units },
        };
      }),
    ));
}
