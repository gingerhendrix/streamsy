/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within the fresh database scope. */
/**
 * StateTable and FoldByKey on SQLite, Postgres, MySQL and the memory backend. Every
 * target runs the same histories, so rows, epochs and page order must agree with SQLite.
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
  Predicate,
  Result,
  Schema,
} from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, MemoryStorage, Streamsy, StorageOwner } from "@streamsy/core";
import { SqlStorage } from "@streamsy/storage";
import { BunStorage } from "@streamsy/storage/bun";
import {
  CheckpointStore,
  FoldByKey,
  Projection,
  ProjectionFault,
  StateTable,
} from "@streamsy/projection";
import { byCodePoint } from "../../src/state-table-memory.ts";
import { Facts, Table as SumTable, Workspace, fold } from "./fold-by-key.ts";
import {
  freshDatabase,
  sqlDialects,
  type SqlDialect,
} from "../../../storage/test/dialects/support.ts";
import { failCheckpointWrites } from "./owner-parts.ts";

const TIMEOUT_MS = 60_000;

const Row = Schema.Struct({ id: Schema.String, count: Schema.Finite });

class Board extends Streamsy.state<Board>()("StateTableDialects/Board", "state-dialects/:id", {
  params: { id: Schema.String },
  collections: { issue: { schema: Row, key: "id" } },
}) {}

const BoardTable = StateTable.define(Board);

type Entry = DurableState.Entry<typeof Board.collections>;

const group = Streamsy.group(Board, Facts, Workspace);

const commits = CheckpointStore.layer;

const migrated = <A, E, R>(layer: Layer.Layer<A, E, R>) =>
  Layer.effectDiscard(StateTable.migrate).pipe(Layer.provideMerge(layer));

// A read limit of 3 splits every history below into several pages and units.
const serverHost = (dialect: SqlDialect, url: string) =>
  migrated(
    commits.pipe(
      Layer.provideMerge(SqlStorage.layer(group, { readLimit: 3, client: dialect.client(url) })),
    ),
  );

const sqliteHost = () =>
  migrated(
    commits.pipe(
      Layer.provideMerge(
        BunStorage.layer(group, {
          client: { filename: ":memory:" },
          readLimit: 3,
        }),
      ),
    ),
  );

// The memory host needs no migration: its rows live in the heap of the storage owner.
const memoryHost = () =>
  CheckpointStore.layer.pipe(Layer.provideMerge(MemoryStorage.layer(group, { readLimit: 3 })));

/** What every target provides. SQL targets also provide a `SqlClient`. */
type Services = Extract<
  Layer.Success<ReturnType<typeof serverHost>>,
  Layer.Success<ReturnType<typeof memoryHost>>
>;

interface Target {
  readonly name: "sqlite" | "pg" | "mysql" | "memory";
  readonly server?: SqlDialect;
}

const targets: ReadonlyArray<Target> = [
  { name: "sqlite" },
  { name: "pg", server: sqlDialects.pg },
  { name: "mysql", server: sqlDialects.mysql },
  { name: "memory" },
];

const skipped = (target: Target) => target.server !== undefined && target.server.url === undefined;

const onTarget = <A, E>(
  target: Target,
  body: Effect.Effect<A, E, Services | import("effect").Scope.Scope>,
) => {
  const server = target.server;

  if (target.name === "memory")
    return Effect.runPromise(body.pipe(Effect.provide(memoryHost()), Effect.scoped));

  if (server === undefined)
    return Effect.runPromise(body.pipe(Effect.provide(sqliteHost()), Effect.scoped));

  if (server.url === undefined) throw new Error(`Missing test URL for ${server.name}`);

  return Effect.runPromise(
    freshDatabase(server, server.url).pipe(
      Effect.flatMap((url) => body.pipe(Effect.provide(serverHost(server, url)))),
      Effect.scoped,
    ),
  );
};

const transaction = <A, E, R>(body: Effect.Effect<A, E, R>) =>
  Effect.flatMap(StorageOwner, (owner) => owner.withTransaction(body));

const upsert = (id: string, count: number): Entry => DurableState.upsert("issue", { id, count });

const append = (id: string, entries: ReadonlyArray<Entry>) =>
  Effect.gen(function* () {
    const stream = yield* Board;
    const changes = DurableState.changes(Board, entries);

    if (!Array.isReadonlyArrayNonEmpty(changes)) throw new Error("Expected changes");

    return yield* stream.at({ id }).append(changes);
  });

const create = (id: string) => Effect.flatMap(Board, (stream) => stream.at({ id }).create());

const MemoryRows = Symbol.for("@streamsy/projection/internal/StateTableMemoryRows");

const StoreKey = Symbol.for("@streamsy/projection/internal/StateTableStore");

const MemoryDump = Schema.Struct({
  head: Schema.UndefinedOr(
    Schema.Struct({
      applied_offset: Schema.String,
      epoch: Schema.Finite,
      snapshot_open: Schema.Finite,
    }),
  ),
  rows: Schema.Array(
    Schema.Struct({
      collection: Schema.String,
      key: Schema.String,
      value: Schema.String,
      epoch: Schema.Finite,
    }),
  ),
});

interface DumpRow {
  readonly collection: string;
  readonly row_key: string;
}

/** The committed rows and head of a memory table, in the shape of the SQL dump. */
const memoryDatabase = (stream: string) =>
  Effect.map(StorageOwner, (owner) => {
    // A bound table and the memory store expose the rows under private registry symbols.
    const bound: unknown = BoardTable.at({ id: "dump" });
    const storeOf = Predicate.hasProperty(bound, StoreKey) ? bound[StoreKey] : undefined;
    const store = Predicate.isFunction(storeOf) ? storeOf(owner) : undefined;

    if (!Predicate.hasProperty(store, MemoryRows) || !Predicate.isFunction(store[MemoryRows]))
      throw new Error("Expected the memory StateTable store");

    const { head, rows } = Schema.decodeUnknownSync(MemoryDump)(store[MemoryRows](stream));

    return {
      rows: Array.sort(
        Array.map(rows, ({ collection, key, value, epoch }) => ({
          collection,
          row_key: key,
          value,
          epoch,
        })),
        Order.combine(
          Order.mapInput(byCodePoint, (row: DumpRow) => row.collection),
          Order.mapInput(byCodePoint, (row: DumpRow) => row.row_key),
        ),
      ),
      heads: head === undefined ? [] : [{ ...head }],
    };
  });

/** The rows and head of one table, as the database or the memory store holds them. */
const database = (id: string) =>
  Effect.gen(function* () {
    const client = yield* Effect.serviceOption(SqlClient.SqlClient);
    const stream = Board.address({ id }).id;

    if (Option.isNone(client)) return yield* memoryDatabase(stream);
    const sql = client.value;

    const rows = yield* sql<{
      readonly collection: string;
      readonly row_key: string;
      readonly value: string;
      readonly epoch: unknown;
    }>`SELECT collection, row_key, value, epoch FROM streamsy_state_rows WHERE stream_id = ${stream} ORDER BY collection, row_key`;

    const heads = yield* sql<{
      readonly applied_offset: string;
      readonly epoch: unknown;
      readonly snapshot_open: unknown;
    }>`SELECT applied_offset, epoch, snapshot_open FROM streamsy_state_heads WHERE stream_id = ${stream}`;

    return {
      rows: Array.map(rows, (row) => ({ ...row, epoch: Number(row.epoch) })),
      heads: Array.map(heads, (head) => ({
        applied_offset: head.applied_offset,
        epoch: Number(head.epoch),
        snapshot_open: Number(head.snapshot_open),
      })),
    };
  });

/** Every key in byte order, the order of SQLite's BINARY collation. */
const ORDERED = ["Z", "a", "a b", "ab", "z", "z ", "ß", "é", "", "😀"] as const;

// Not sorted, so that insertion order cannot explain the result.
const SHUFFLED = ["é", "😀", "z ", "a b", "Z", "", "ab", "a", "ß", "z"] as const;

/** Every row of `id`'s table, page by page. */
const pages = (id: string, limit: number) =>
  Effect.gen(function* () {
    const table = BoardTable.at({ id });
    const keys: string[] = [];
    let after: string | undefined;

    do {
      const page = yield* table.list("issue", { after, limit });
      keys.push(...Array.map(page.rows, (row) => row.key));
      after = page.next;
    } while (after !== undefined);

    return keys;
  });

/** A key or collection each server dialect cannot store, with the fault message it gives. */
const unstorable = {
  pg: {
    key: "a\u0000b",
    message: "StateTable row_key contains a NUL character",
  },
  mysql: {
    key: "😀".repeat(193),
    message: "StateTable row_key has 193 characters; the MySQL limit is 192",
  },
} as const;

/** Register the StateTable and FoldByKey cases for every dialect. */
export const registerStateTableDialects = () => {
  for (const target of targets) {
    describe.skipIf(skipped(target))(`${target.name} StateTable`, () => {
      test(
        "migrate is idempotent and an empty table reads empty",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              // A memory owner has no tables, so migrate does nothing there.
              yield* StateTable.migrate;
              const table = BoardTable.at({ id: "empty" });
              expect(yield* table.offset()).toBe("-1");
              expect(yield* table.get("issue", "missing")).toEqual({
                offset: "-1",
                value: undefined,
              });
              expect((yield* table.getMany("issue", ["missing"])).rows).toEqual(new Map());
              expect(yield* table.list("issue", { limit: 2 })).toEqual({
                offset: "-1",
                rows: [],
                next: undefined,
              });
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        "runs, sync, snapshots and resets give SQLite's rows, epochs and byte-ordered pages",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const id = "history";
              const table = BoardTable.at({ id });
              yield* create(id);

              // A run applies slices through `process`.
              yield* append(id, [
                ...Array.map(SHUFFLED, (key, i) => upsert(key, i)),
                upsert("gone", 0),
                DurableState.remove("issue", "gone"),
              ]);
              yield* Projection.run(table);
              expect(yield* pages(id, 3)).toEqual(ORDERED);
              expect((yield* database(id)).heads[0]).toMatchObject({
                epoch: 0,
                snapshot_open: 0,
              });

              // `sync` replays a gap. The snapshot drops the rows it did not write.
              const kept = Array.filter(SHUFFLED, (key) => key !== "Z" && key !== "a");

              const synced = yield* append(id, [
                DurableState.snapshotStart(),
                ...Array.map(kept, (key, i) => upsert(key, 100 + i)),
                DurableState.snapshotEnd(),
              ]);

              yield* transaction(table.sync());
              expect(yield* table.offset()).toBe(synced.offset);
              expect(yield* pages(id, 4)).toEqual(ORDERED.slice(2));
              expect((yield* database(id)).heads[0]).toMatchObject({
                epoch: 1,
                snapshot_open: 0,
              });

              // The runner's checkpoint is behind the head, so its slice replays nothing twice.
              yield* Projection.run(table);
              expect(yield* pages(id, 1)).toEqual(ORDERED.slice(2));
              expect((yield* database(id)).heads[0]).toMatchObject({
                epoch: 1,
                snapshot_open: 0,
              });

              const first = yield* table.list("issue", { limit: 2 });
              expect(first.next).toBe("ab");
              expect(Array.map(first.rows, (row) => row.key)).toEqual(["a b", "ab"]);
              const rest = yield* table.list("issue", { after: "z" });
              expect(Array.map(rest.rows, (row) => row.key)).toEqual(ORDERED.slice(5));
              expect(rest.next).toBeUndefined();
              expect((yield* table.get("issue", "é")).value).toEqual({
                id: "é",
                count: 100,
              });
              // Keys that differ only by a trailing space or by case are different rows.
              expect((yield* table.get("issue", "z ")).value).toEqual({
                id: "z ",
                count: 102,
              });
              expect((yield* table.get("issue", "A B")).value).toBeUndefined();

              const many = yield* table.getMany("issue", [...ORDERED, "missing"]);
              expect(new Set(many.rows.keys())).toEqual(new Set(ORDERED.slice(2)));

              // An open snapshot keeps the old rows until it ends; a reset clears them.
              yield* append(id, [DurableState.snapshotStart(), upsert("open", 1)]);
              yield* Projection.run(table);
              expect((yield* database(id)).heads[0]).toMatchObject({
                epoch: 2,
                snapshot_open: 1,
              });
              expect((yield* pages(id, 5)).length).toBe(ORDERED.length - 1);
              yield* StateTable.reset(table);
              yield* append(id, [upsert("après", 1)]);
              yield* Projection.run(table);
              expect((yield* database(id)).heads[0]).toMatchObject({
                epoch: 2,
                snapshot_open: 0,
              });
              expect((yield* table.list("issue")).rows).toEqual([
                { key: "après", value: { id: "après", count: 1 } },
              ]);
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        "a snapshot syncs, and gives every row and the tail in one transaction",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const id = "snapshot";
              const table = BoardTable.at({ id });
              const source = StateTable.snapshots(BoardTable);
              const stream = Board.address({ id }).id;
              expect(Option.isNone(yield* source.snapshot(stream))).toBe(true);

              yield* create(id);

              const written = yield* append(id, [
                ...Array.map(SHUFFLED, (key, i) => upsert(key, i)),
                upsert("gone", 0),
                DurableState.remove("issue", "gone"),
              ]);

              // No runner has run, so the snapshot itself applies the stream.
              const own = yield* table.snapshot();
              expect(own).toMatchObject({ offset: written.offset, open: false });
              expect(Array.map(own.rows, (row) => row.key)).toEqual(ORDERED);
              expect(yield* table.offset()).toBe(written.offset);

              const found = Option.getOrThrow(yield* source.snapshot(stream));
              expect(found).toEqual({ offset: own.offset, rows: own.rows });

              // Several readers at once, each with its own transaction.
              const more = yield* append(id, [upsert("ab", 100)]);

              const together = yield* Effect.all(
                Array.makeBy(4, () => source.snapshot(stream)),
                { concurrency: "unbounded" },
              );

              for (const one of together) expect(Option.getOrThrow(one).offset).toBe(more.offset);

              yield* append(id, [DurableState.snapshotStart(), upsert("a", 5)]);
              expect((yield* table.snapshot()).open).toBe(true);
              expect(Option.isNone(yield* source.snapshot(stream))).toBe(true);
              yield* append(id, [DurableState.snapshotEnd()]);
              expect(Option.getOrThrow(yield* source.snapshot(stream)).rows).toEqual([
                { type: "issue", key: "a", value: { id: "a", count: 5 } },
              ]);
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        "clear and rebuild restore the same rows and leave the checkpoint alone",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const id = "rebuild";
              const table = BoardTable.at({ id });
              const store = yield* CheckpointStore;
              yield* create(id);
              yield* append(id, [
                ...Array.map(SHUFFLED, (key, i) => upsert(key, i)),
                DurableState.reset(),
                upsert("a", 1),
                DurableState.snapshotStart(),
                upsert("b", 2),
                DurableState.snapshotEnd(),
                upsert("😀", 3),
                DurableState.remove("issue", "b"),
              ]);
              yield* Projection.run(table);
              const before = yield* database(id);
              const checkpoint = yield* store.load(table);
              expect(Array.map(before.rows, (row) => row.row_key)).toEqual(["😀"]);

              yield* StateTable.rebuild(table);
              expect(yield* database(id)).toEqual(before);
              expect(yield* store.load(table)).toEqual(checkpoint);

              yield* StateTable.clear(table);
              expect(yield* database(id)).toEqual({ rows: [], heads: [] });
              expect(yield* table.offset()).toBe("-1");
              yield* transaction(table.sync());
              expect(yield* database(id)).toEqual(before);
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        "a failed unit rolls back its rows, head and checkpoint",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const id = "rollback";
              const table = BoardTable.at({ id });
              const store = yield* CheckpointStore;
              yield* create(id);
              yield* append(id, [upsert("a", 1)]);
              yield* Projection.run(table);
              const before = yield* database(id);
              const checkpoint = yield* store.load(table);
              yield* append(id, [DurableState.snapshotStart(), upsert("b", 2), upsert("é", 3)]);

              const failed = yield* Projection.run(table).pipe(
                failCheckpointWrites("storage", "forced"),
                Effect.flip,
              );

              expect(failed).toMatchObject({
                phase: "checkpoint",
                message: "forced",
              });
              expect(yield* database(id)).toEqual(before);
              expect(yield* store.load(table)).toEqual(checkpoint);
              yield* Projection.run(table);
              expect(yield* pages(id, 2)).toEqual(["a", "b", "é"]);
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        target.server === undefined
          ? `${target.name} stores long keys and keys with NUL`
          : `a key that ${target.name} cannot store fails the unit before any write`,
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const id = "limits";
              const table = BoardTable.at({ id });
              yield* create(id);
              yield* append(id, [upsert("a", 1)]);
              yield* Projection.run(table);
              const before = yield* database(id);

              if (target.name === "sqlite" || target.name === "memory") {
                for (const { key } of [unstorable.pg, unstorable.mysql]) {
                  yield* append(id, [upsert(key, 2)]);
                  yield* Projection.run(table);
                  expect((yield* table.get("issue", key)).value).toEqual({
                    id: key,
                    count: 2,
                  });
                }

                return;
              }

              const bad = unstorable[target.name];
              yield* append(id, [upsert("b", 2), upsert(bad.key, 3)]);
              const failed = yield* Projection.run(table).pipe(Effect.flip);
              expect(failed).toBeInstanceOf(ProjectionFault);
              expect(failed).toMatchObject({
                phase: "handler",
                reason: { _tag: "InvalidRecord" },
              });
              expect(Schema.is(ProjectionFault)(failed) && failed.isRetryable).toBe(false);
              expect(failed.message).toContain(bad.message);
              expect(yield* database(id)).toEqual(before);
              // Reads of such a key find no row instead of failing.
              expect((yield* table.get("issue", bad.key)).value).toBeUndefined();
              expect((yield* table.getMany("issue", [bad.key, "a"])).rows.size).toBe(1);

              // A delete of such a key has no row to delete.
              const deletes = BoardTable.at({ id: "deletes" });
              yield* create("deletes");
              yield* append("deletes", [DurableState.remove("issue", bad.key), upsert("c", 1)]);
              yield* Projection.run(deletes);
              expect(yield* pages("deletes", 2)).toEqual(["c"]);

              if (target.name !== "mysql") return;
              // The longest storable key is 192 characters, here 768 bytes.
              const longest = BoardTable.at({ id: "longest" });
              yield* create("longest");
              yield* append("longest", [upsert("😀".repeat(192), 1)]);
              yield* Projection.run(longest);
              expect(yield* pages("longest", 1)).toEqual(["😀".repeat(192)]);

              // Collections are limited to 64 characters.
              const collection = BoardTable.at({ id: "collection" });
              yield* create("collection");
              const stream = yield* Board;
              yield* stream.wire.append(Board.address({ id: "collection" }).id, {
                contentType: "application/json",
                data: new TextEncoder().encode(
                  `{"type":"${"c".repeat(65)}","key":"k","value":{"id":"k","count":1},"headers":{"operation":"insert"}}`,
                ),
              });
              expect((yield* Projection.run(collection).pipe(Effect.flip)).message).toContain(
                "StateTable collection has 65 characters; the MySQL limit is 64",
              );
            }),
          ),
        TIMEOUT_MS,
      );

      test(
        "FoldByKey folds into byte-ordered rows and rejects keys the table cannot store",
        () =>
          onTarget(
            target,
            Effect.gen(function* () {
              const facts = yield* Facts;
              const params = { workspace: "fold", source: "events" };

              const sums = Projection.process({
                id: "dialect-sums",
                params: { workspace: Schema.String, source: Schema.String },
                inputs: { facts: Facts },
                outputs: { state: Workspace },
                transaction: true,
                process: FoldByKey.process(SumTable, {
                  output: "state",
                  collection: "sum",
                  key: (record) => record.id,
                  fold,
                }),
              }).at(params);

              yield* facts.at(params).create();
              yield* facts.at(params).append(
                Array.flatMap(SHUFFLED, (id, i) => [
                  { id, n: i },
                  { id, n: 1 },
                ]),
              );
              yield* Projection.run(sums);
              const table = SumTable.at({ workspace: "fold" });
              // FoldByKey syncs the table before each unit, so the last unit's rows need a sync.
              yield* transaction(table.sync());

              expect((yield* table.list("sum")).rows).toEqual(
                Array.map(ORDERED, (id) => ({
                  key: id,
                  value: { id, count: SHUFFLED.indexOf(id) + 1 },
                })),
              );

              if (target.name === "sqlite" || target.name === "memory") return;
              const bad = unstorable[target.name];
              const workspace = yield* Workspace;
              const tail = yield* workspace.at({ workspace: "fold" }).head();
              yield* facts.at(params).append([{ id: bad.key, n: 1 }]);
              const failed = yield* Projection.run(sums).pipe(Effect.flip);
              expect(failed).toMatchObject({
                phase: "handler",
                reason: { _tag: "OutputRejected" },
              });
              expect(failed.message).toContain(bad.message);
              // The fault comes before the append, so the State stream is unchanged.
              expect((yield* workspace.at({ workspace: "fold" }).head()).offset).toBe(tail.offset);
            }),
          ),
        TIMEOUT_MS,
      );
    });
  }

  for (const target of targets) {
    const server = target.server;

    // SQLite and memory have one writer per owner, so only server dialects race.
    if (server === undefined) continue;
    describe.skipIf(server.url === undefined)(`${target.name} StateTable runners`, () => {
      test(
        "two runners on one binding from two pools apply a gap once",
        async () => {
          if (server.url === undefined) return;
          const baseUrl = server.url;

          await Effect.runPromise(
            Effect.gen(function* () {
              const url = yield* freshDatabase(server, baseUrl);
              // Build one host first, so the second finds the tables migrated.
              const first = yield* Layer.build(serverHost(server, url));
              const second = yield* Layer.build(serverHost(server, url));
              const id = "race";
              const table = BoardTable.at({ id });

              yield* Effect.gen(function* () {
                yield* create(id);
                yield* append(id, [upsert("a", 1)]);
                yield* Projection.run(table);
                yield* append(id, [
                  DurableState.snapshotStart(),
                  upsert("b", 2),
                  upsert("c", 3),
                  DurableState.snapshotEnd(),
                  DurableState.snapshotStart(),
                  upsert("😀", 4),
                ]);
              }).pipe(Effect.provide(first));

              // Both runners read their first page before either opens its transaction.
              const both = yield* Deferred.make<void>();
              let arrived = 0;

              const runner = (context: Context.Context<Services>) =>
                Effect.gen(function* () {
                  const stream = yield* Board;
                  let waited = false;

                  const gated = {
                    ...stream,
                    wire: {
                      ...stream.wire,
                      read: (...args: Parameters<typeof stream.wire.read>) =>
                        Effect.suspend(() => {
                          if (waited) return stream.wire.read(...args);
                          waited = true;
                          arrived += 1;

                          return (
                            arrived === 2 ? Deferred.succeed(both, undefined) : Effect.void
                          ).pipe(
                            Effect.andThen(Deferred.await(both)),
                            Effect.andThen(stream.wire.read(...args)),
                          );
                        }),
                    },
                  };

                  return yield* Projection.run(table).pipe(
                    Effect.provideService(Board, gated),
                    Effect.result,
                  );
                }).pipe(Effect.provide(context));

              const outcomes = yield* Effect.all([runner(first), runner(second)], {
                concurrency: 2,
              });

              for (const outcome of outcomes)
                if (Result.isFailure(outcome))
                  expect(
                    Schema.is(ProjectionFault)(outcome.failure) && outcome.failure.isRetryable,
                  ).toBe(true);
              expect(Array.some(outcomes, Result.isSuccess)).toBe(true);

              yield* Effect.gen(function* () {
                yield* Projection.run(table);
                const stored = yield* database(id);
                // A second apply of the gap would open two more snapshots.
                expect(stored.heads[0]).toMatchObject({
                  epoch: 2,
                  snapshot_open: 1,
                });
                expect(Array.map(stored.rows, ({ row_key, epoch }) => [row_key, epoch])).toEqual([
                  ["b", 1],
                  ["c", 1],
                  ["😀", 2],
                ]);
                const tail = yield* (yield* Board).at({ id }).head();
                expect(stored.heads[0]?.applied_offset).toBe(tail.offset);
              }).pipe(Effect.provide(first));
            }).pipe(Effect.scoped),
          );
        },
        TIMEOUT_MS,
      );
    });
  }
};
