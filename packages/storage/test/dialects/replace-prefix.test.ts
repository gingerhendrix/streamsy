// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
/* oxlint-disable effecttsgo/async-function -- Bun owns the database fixtures. */
/**
 * `ReplacePrefix` on each SQL dialect: the plan of its copy statement on a long stream, its
 * rollback, and its locks. The storage contract covers what it stores.
 */
import { describe, expect, test } from "vitest";
import {
  Array,
  Context,
  Deferred,
  Effect,
  Fiber,
  Layer,
  Result,
  Schedule,
  Schema,
  type Scope,
} from "effect";
import { SqlClient, Statement } from "effect/sql";
import {
  HeadMessages,
  type HeadMessage,
  type Mutation,
  type Offset,
  type ReadResult,
  StorageOwner,
  type StorageOwnerApi,
  type StorageShape,
  StreamId,
  StreamsyOffset,
} from "@streamsy/core";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { SqlStorage } from "@streamsy/storage";
import { storageLayer } from "../../src/storage.ts";
import { BunStorage } from "@streamsy/storage/bun";
import { partsOf } from "../support/owner-parts.ts";
import { dialectClient, freshDatabase, sqlDialects, type SqlDialect } from "./support.ts";

const TIMEOUT_MS = 120_000;

/** Messages in the long stream. The plan of the copy must not depend on this number. */
const LONG = 30_000;

const id = StreamId.make("long");

const encode = (text: string) => new TextEncoder().encode(text);

const offsetAt = (sequence: number) =>
  StreamsyOffset.make(`${String(sequence).padStart(16, "0")}_${"0".repeat(16)}`);

const write = (text: string) => HeadMessages.Write({ data: encode(text) });

const create = (count: number): Mutation => ({
  operations: [
    {
      _tag: "Create",
      record: {
        id,
        config: { contentType: "text/plain", createdAt: 0 },
        lifecycle: { closed: false, softDeleted: false },
        currentOffset: offsetAt(count),
      },
      initialMessages: Array.makeBy(count, (index) => ({
        offset: offsetAt(index + 1),
        timestamp: index,
        data: encode(`message ${index + 1}`),
      })),
    },
  ],
});

const replace = (through: number, head: ReadonlyArray<HeadMessage>): Mutation => ({
  operations: [
    {
      _tag: "ReplacePrefix",
      streamId: id,
      through: offsetAt(through),
      expectedCreatedAt: 0,
      expectedOldest: offsetAt(1),
      head,
    },
  ],
});

interface Host {
  readonly sql: SqlClient.SqlClient;
  readonly storage: StorageShape;
  readonly owner: StorageOwnerApi;
}

interface Target {
  readonly name: "sqlite" | "pg" | "mysql";
  readonly skip: boolean;
  readonly use: <A, E>(body: (host: Host) => Effect.Effect<A, E, Scope.Scope>) => Promise<A>;
}

const hostOf = (context: Context.Context<SqlClient.SqlClient | StorageOwner>): Host => ({
  sql: Context.get(context, SqlClient.SqlClient),
  storage: partsOf(context).storage,
  owner: Context.get(context, StorageOwner),
});

const server = (dialect: SqlDialect): Target => ({
  name: dialect.name,
  skip: dialect.url === undefined,
  use: (body) =>
    Effect.runPromise(
      freshDatabase(dialect, dialect.url ?? "").pipe(
        Effect.flatMap((url) =>
          Layer.build(storageLayer().pipe(Layer.provideMerge(dialectClient(dialect, url)))),
        ),
        Effect.flatMap((context) => body(hostOf(context))),
        Effect.scoped,
      ),
    ),
});

const targets: ReadonlyArray<Target> = [
  {
    name: "sqlite",
    skip: false,
    use: (body) =>
      Effect.runPromise(
        Layer.build(BunStorage.layerProtocol({ client: { filename: ":memory:" } })).pipe(
          Effect.flatMap((context) => body(hostOf(context))),
          Effect.scoped,
        ),
      ),
  },
  server(sqlDialects.pg),
  server(sqlDialects.mysql),
];

type Recorded = readonly [query: string, params: ReadonlyArray<unknown>];

/** Run `effect` and keep each statement that takes a list of offsets. */
const recordLists = <A, E, R>(effect: Effect.Effect<A, E, R>) => {
  const statements: Array<Recorded> = [];

  return effect.pipe(
    Effect.provideService(Statement.CurrentTransformer, (statement) =>
      Effect.sync(() => {
        const [query, params] = statement.compile();

        if (/json_each|json_array_elements_text|JSON_TABLE/u.test(query))
          statements.push([query, params]);

        return statement;
      }),
    ),
    Effect.as(statements),
  );
};

/** The plan of a recorded statement, as text. */
const explain = (target: Target, sql: SqlClient.SqlClient, [query, params]: Recorded) =>
  sql
    .unsafe(`${target.name === "sqlite" ? "EXPLAIN QUERY PLAN" : "EXPLAIN"} ${query}`, params)
    .pipe(Effect.map((rows) => JSON.stringify(rows)));

/** The plan step that looks up each message by its whole key. */
const BY_KEY = {
  sqlite: /SEARCH m USING (COVERING )?INDEX \w+ \(stream_id=\? AND msg_offset=\?\)/u,
  pg: /Index (Only )?Scan using streamsy_messages_pkey on streamsy_messages m/u,
  mysql: /"table":"m","partitions":null,"type":"eq_ref"/u,
};

/** The place in the head that the fault below hits: past the first copy statement. */
const FAULT_PLACE = 1_500;

/** Make storage refuse the insert at one offset, as a failing disk or constraint would. */
const refuseInsert = (target: Target, sql: SqlClient.SqlClient, offset: string) =>
  sql.unsafe(
    target.name === "sqlite"
      ? `CREATE TRIGGER refuse BEFORE INSERT ON streamsy_messages WHEN NEW.msg_offset = '${offset}'
 BEGIN SELECT RAISE(ABORT, 'refused'); END`
      : `ALTER TABLE streamsy_messages ADD CONSTRAINT refuse CHECK (msg_offset <> '${offset}')`,
  );

for (const target of targets)
  describe.skipIf(target.skip)(`${target.name} ReplacePrefix`, () => {
    test(
      "a copy looks up each message by key in a stream of 30,000 messages",
      () =>
        target.use(({ owner, sql, storage }) =>
          Effect.gen(function* () {
            yield* storage.mutate(create(LONG));

            // SQLite keeps no statistics unless the application runs ANALYZE, and its plan must
            // be right without them. A server collects them in the background. Postgres can
            // choose a hash join before that, which reads the stream once for each statement.
            if (target.name === "pg") yield* sql`ANALYZE streamsy_messages`;

            const copies = Array.makeBy(2_500, (index) =>
              HeadMessages.Copy({ offset: offsetAt(index * 10 + 1) }),
            );

            const statements = yield* recordLists(
              owner
                .withTransaction(
                  storage
                    .mutate(replace(LONG, [write("start"), ...copies, write("end")]))
                    // Roll back, so that the plans below see the long stream.
                    .pipe(Effect.andThen(Effect.fail("rollback" as const))),
                )
                .pipe(Effect.flip),
            );

            // Three batches of at most 1,000 offsets, each checked and then copied.
            expect(Array.map(statements, ([query]) => query.startsWith("INSERT INTO"))).toEqual([
              false,
              false,
              false,
              true,
              true,
              true,
            ]);

            for (const statement of statements)
              expect(yield* explain(target, sql, statement)).toMatch(BY_KEY[target.name]);
          }),
        ),
      TIMEOUT_MS,
    );

    test(
      "a failed insert rolls the whole replace back",
      () =>
        target.use(({ sql, storage }) =>
          Effect.gen(function* () {
            yield* storage.mutate(create(3_000));
            const before = yield* storage.messages(id, {});
            yield* refuseInsert(
              target,
              sql,
              `${String(2_999).padStart(16, "0")}_${String(FAULT_PLACE).padStart(16, "0")}`,
            );

            const copies = Array.makeBy(2_500, (index) =>
              HeadMessages.Copy({ offset: offsetAt(index + 1) }),
            );

            const failure = yield* Effect.flip(
              storage.mutate(replace(3_000, [write("start"), ...copies, write("end")])),
            );

            expect(failure).toMatchObject({
              _tag: "StorageFault",
              operation: "mutate.copy-message",
            });
            expect(yield* storage.messages(id, {})).toEqual(before);
          }),
        ),
      TIMEOUT_MS,
    );
  });

const contentType = "application/json";

const rowMessage = (key: number, value: number) =>
  encode(
    JSON.stringify({ type: "row", key: String(key), value, headers: { operation: "upsert" } }),
  );

const StoredRow = Schema.fromJsonString(
  Schema.Struct({
    key: Schema.optionalKey(Schema.String),
    value: Schema.optionalKey(Schema.Finite),
  }),
);

/** Two hosts on one database, as two processes would be. */
const withWriters = <A, E>(
  dialect: SqlDialect,
  use: (left: Connected, right: Connected) => Effect.Effect<A, E, Scope.Scope>,
) =>
  Effect.runPromise(
    freshDatabase(dialect, dialect.url ?? "").pipe(
      Effect.flatMap((url) => {
        const host = Layer.build(SqlStorage.layerProtocol({ client: dialect.client(url) })).pipe(
          Effect.map((context): Connected => ({
            reader: Context.get(context, StreamsReader),
            writer: Context.get(context, StreamsWriter),
            storage: partsOf(context).storage,
            owner: Context.get(context, StorageOwner),
          })),
        );

        // One after the other, so that the second finds the schema.
        return Effect.flatMap(host, (left) => Effect.flatMap(host, (right) => use(left, right)));
      }),
      Effect.scoped,
    ),
  );

for (const dialect of [sqlDialects.pg, sqlDialects.mysql])
  describe.skipIf(dialect.url === undefined)(`${dialect.name} compact races`, () => {
    test(
      "compacts and appends from two pools keep every row",
      () =>
        withWriters(dialect, (left, right) =>
          Effect.gen(function* () {
            for (let race = 0; race < 10; race++) {
              const stream = StreamId.make(`race/${race}`);
              yield* left.writer.create(stream, { contentType });

              const append = (writer: Connected["writer"], value: number) =>
                writer.append(stream, { contentType, data: rowMessage(value % 7, value) });

              for (let value = 0; value < 40; value++) yield* append(left.writer, value);

              yield* Effect.all(
                [
                  left.writer.compact(stream, { through: offsetAt(40) }),
                  right.writer.compact(stream, { through: offsetAt(20 + race) }),
                  right.writer.compact(stream, { through: offsetAt(1 + race) }),
                  Effect.forEach(
                    Array.makeBy(20, (n) => 40 + n),
                    (value) => append(right.writer, value),
                  ),
                ],
                { concurrency: "unbounded", discard: true },
              );

              const rows = new Map<string, number>();

              for (const { data } of yield* right.storage.messages(stream, {})) {
                const { key, value } = yield* Schema.decodeEffect(StoredRow)(
                  new TextDecoder().decode(data),
                );

                if (key !== undefined && value !== undefined) rows.set(key, value);
              }

              expect(rows).toEqual(
                new Map(Array.makeBy(60, (value) => [String(value % 7), value] as const)),
              );
            }
          }),
        ),
      TIMEOUT_MS,
    );

    test(
      "a trim through the tail does not block an append to the stream with the next id",
      () =>
        withWriters(dialect, (left, right) =>
          Effect.gen(function* () {
            const [a, b] = [StreamId.make("a"), StreamId.make("b")];
            const message = { contentType, data: encode("1") };
            // `b` holds no message, so its first one goes next to the last one of `a`.
            yield* left.writer.create(b, { contentType });
            yield* left.writer.create(a, { contentType });

            for (let n = 0; n < 3; n++) yield* left.writer.append(a, message);

            const trimmed = yield* Deferred.make<void>();
            const proceed = yield* Deferred.make<void>();

            const trim = yield* left.owner
              .withTransaction(
                left.writer.trim(a, { through: offsetAt(3) }).pipe(
                  Effect.tap(() => Deferred.succeed(trimmed, undefined)),
                  Effect.tap(() => Deferred.await(proceed)),
                ),
              )
              .pipe(Effect.forkScoped);

            yield* Deferred.await(trimmed);

            // The trim holds its locks here. An append to `a` waits for them, and one to `b`
            // does not. A commit cannot be interrupted, so both run in their own fibers.
            const same = yield* Effect.forkScoped(right.writer.append(a, message));
            const next = yield* Effect.forkScoped(right.writer.append(b, message));

            const first = yield* Effect.race(
              Effect.as(Fiber.await(next), "next"),
              Effect.as(Effect.sleep("5 seconds"), "blocked"),
            );

            const waits = same.pollUnsafe() === undefined;
            yield* Deferred.succeed(proceed, undefined);
            expect(first).toBe("next");
            expect(waits).toBe(true);
            expect(yield* Fiber.join(trim)).toEqual({ removed: 3 });
            yield* Fiber.join(same);

            expect(yield* right.storage.messages(a, {})).toHaveLength(1);
            expect(yield* right.storage.messages(b, {})).toHaveLength(1);
          }),
        ),
      TIMEOUT_MS,
    );

    test(
      "a reader in another pool gets every message or OffsetGone while trims commit",
      () =>
        withWriters(dialect, (left, right) =>
          Effect.gen(function* () {
            const stream = StreamId.make("trimmed");
            yield* left.writer.create(stream, { contentType });
            let restarts = 0;

            const append = Effect.forEach(
              Array.makeBy(150, (n) => n + 1),
              (n) => left.writer.append(stream, { contentType, data: encode(String(n)) }),
              { discard: true },
            );

            const trims = Effect.forEach(
              Array.makeBy(14, (n) => (n + 1) * 10),
              (n) =>
                left.writer.trim(stream, { through: offsetAt(n) }).pipe(
                  Effect.retry({
                    while: ({ _tag: tag }) => tag === "InvalidTrimRequest",
                    schedule: Schedule.spaced("2 millis"),
                  }),
                ),
              { discard: true },
            );

            const read = Effect.gen(function* () {
              let cursor: Offset | "-1" = "-1";
              let last = 0;

              while (last < 150) {
                const page: Result.Result<ReadResult, { readonly _tag: string }> =
                  yield* Effect.result(right.reader.read(stream, { offset: cursor }));

                if (Result.isFailure(page)) {
                  expect(page.failure._tag).toBe("OffsetGone");
                  cursor = "-1";
                  last = 0;
                  restarts++;
                  continue;
                }

                for (const { data } of page.success.messages) {
                  const n = Number(new TextDecoder().decode(data));

                  // From a cursor there is no gap. From the start, the first can be any.
                  if (last > 0) expect(n).toBe(last + 1);
                  last = n;
                }

                cursor = page.success.nextOffset;
                yield* Effect.sleep("3 millis");
              }
            });

            yield* Effect.all([append, trims, read, read], {
              concurrency: "unbounded",
              discard: true,
            });
            expect(yield* right.storage.messages(stream, {})).toHaveLength(10);
            expect(restarts).toBeLessThan(150);
          }),
        ),
      TIMEOUT_MS,
    );

    test(
      "a fork racing a compact of its source leaves one of them refused",
      () =>
        withWriters(dialect, (left, right) =>
          Effect.gen(function* () {
            for (let race = 0; race < 10; race++) {
              const stream = StreamId.make(`fork/${race}/source`);
              yield* left.writer.create(stream, { contentType });

              for (let value = 0; value < 5; value++)
                yield* left.writer.append(stream, { contentType, data: rowMessage(value, value) });

              const [compacted, forked] = yield* Effect.all(
                [
                  Effect.result(left.writer.compact(stream, { through: offsetAt(4) })),
                  Effect.result(right.writer.fork(StreamId.make(`fork/${race}/child`), stream)),
                ],
                { concurrency: 2 },
              );

              const outcome = `${tagOf(compacted)} ${tagOf(forked)}`;
              expect(["ok CreateConflict", "InvalidTrimRequest ok"]).toContain(outcome);
            }
          }),
        ),
      TIMEOUT_MS,
    );
  });

interface Connected {
  readonly reader: StreamsReader["Service"];
  readonly writer: StreamsWriter["Service"];
  readonly storage: StorageShape;
  readonly owner: StorageOwnerApi;
}

/** "ok", or the tag of the failure. */
const tagOf = <A, E extends { readonly _tag: string }>(result: Result.Result<A, E>) =>
  Result.match(result, { onSuccess: () => "ok", onFailure: ({ _tag: tag }) => tag });
