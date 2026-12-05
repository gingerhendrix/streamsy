/* oxlint-disable effecttsgo/async-function -- pg owns the database fixture. */
import { expect, it } from "@effect/vitest";
import { Client } from "pg";
import { MemoryStorage, StreamAddress, Frontier } from "@streamsy/core";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import {
  Array,
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Order,
  Redacted,
  Schedule,
  Schema,
  Stream,
} from "effect";
import { AppDb, reader, streams } from "../../examples/task-counts.ts";
import { PostgresCdc } from "../../src/index.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const publication = "slice5_view_publication";

const slot = "slice5_view_slot";

const projectsTable = "slice5_view_projects";

const tasksTable = "slice5_view_tasks";

const Count = Schema.Struct({ projectId: Schema.Int, name: Schema.String, tasks: Schema.Int });

type Count = typeof Count.Type;

const byProject = Order.mapInput(Order.Number, (row: Count) => row.projectId);

/** Stored items with the fields this test reads. */
const Stored = Schema.Array(
  Schema.Struct({
    type: Schema.optionalKey(Schema.String),
    value: Schema.optionalKey(Schema.Unknown),
    headers: Schema.Struct({
      control: Schema.optionalKey(Schema.String),
    }),
  }),
);

const rawAddress = StreamAddress.json(AppDb.address().id, { schema: Schema.Json });

it.skipIf(!logicalUrl)(
  "a View over the connector output follows snapshot, live changes, key moves, deletes and TRUNCATE",
  async () => {
    const url = new URL(logicalUrl ?? "postgres://unused");
    assertLogicalUrl(url);
    const sql = new Client({ connectionString: logicalUrl });
    sql.on("error", () => {});
    await sql.connect();

    const clean = async () => {
      await sql.query(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
        [slot],
      );
      await sql.query(
        `DROP PUBLICATION IF EXISTS ${publication}; DROP TABLE IF EXISTS ${projectsTable}, ${tasksTable}`,
      );
    };

    // The example's declaration, on test tables. Frontier rows are on because it declares `frontier`.
    const connector = PostgresCdc.layer({
      url: Redacted.make(url.toString()),
      publication,
      slot,
      pageSize: 2,
      output: AppDb.address(),
      tables: { projects: { table: projectsTable }, tasks: { table: tasksTable } },
    });

    const runtime = ManagedRuntime.make(
      connector.pipe(Layer.provideMerge(MemoryStorage.layer(streams))),
    );

    const query = (text: string) => Effect.promise(() => sql.query(text));

    /** The same aggregate, computed by Postgres. */
    const fromPostgres = query(
      `SELECT t.project_id AS "projectId", p.name, count(*)::int AS tasks
       FROM ${tasksTable} t JOIN ${projectsTable} p ON p.id = t.project_id
       GROUP BY t.project_id, p.name`,
    ).pipe(
      Effect.map((result) => result.rows),
      Effect.flatMap(Schema.decodeUnknownEffect(Schema.Array(Count))),
      Effect.map((rows) => Array.sort(rows, byProject)),
    );

    const stored = Effect.gen(function* () {
      const db = (yield* AppDb).singleton;

      return yield* Streams.collect(rawAddress).pipe(
        Effect.provideService(StreamsReader, db.wire),
        Effect.flatMap((result) => Schema.decodeUnknownEffect(Stored)(result.items)),
      );
    });

    try {
      await clean();
      await sql.query(
        `CREATE TABLE ${projectsTable} (id int primary key, name text NOT NULL);
         CREATE TABLE ${tasksTable} (id int primary key, project_id int NOT NULL, title text NOT NULL);
         INSERT INTO ${projectsTable} VALUES (1, 'alpha'), (2, 'beta');
         INSERT INTO ${tasksTable} VALUES (1, 1, 'a'), (2, 1, 'b'), (3, 2, 'c');
         CREATE PUBLICATION ${publication} FOR TABLE ${projectsTable}, ${tasksTable}`,
      );

      await runtime.runPromise(
        Effect.gen(function* () {
          const cdc = yield* PostgresCdc.Service;

          const status = Option.getOrThrow(
            yield* cdc.changes.pipe(
              Stream.filter((value) => value.state === "streaming" || value.state === "failed"),
              Stream.runHead,
            ),
          );

          if (status.state === "failed") throw new Error(Option.getOrThrow(status.failure).message);

          const live = yield* reader.open();
          yield* live.caughtUp;

          const counts = live.snapshot.pipe(
            Effect.map(({ rows }) => Array.sort(rows.taskCounts, byProject)),
          );

          /** Wait until the View shows `expected`, then check that Postgres agrees. */
          const expectCounts = Effect.fnUntraced(function* (expected: ReadonlyArray<Count>) {
            const seen = yield* counts.pipe(
              Effect.repeat({
                until: (rows) => JSON.stringify(rows) === JSON.stringify(expected),
                schedule: Schedule.spaced("20 millis"),
              }),
              // On timeout, compare the last rows so the failure shows them.
              Effect.timeoutOrElse({ duration: "20 seconds", orElse: () => counts }),
            );

            expect(seen).toEqual(expected);
            expect(yield* fromPostgres).toEqual(expected);
          });

          // The snapshot.
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 2 },
            { projectId: 2, name: "beta", tasks: 1 },
          ]);

          // Live inserts in one transaction, across both tables.
          yield* query(
            `BEGIN; INSERT INTO ${tasksTable} VALUES (4, 2, 'd'); INSERT INTO ${projectsTable} VALUES (3, 'gamma');
             INSERT INTO ${tasksTable} VALUES (5, 3, 'e'); COMMIT`,
          );
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 2 },
            { projectId: 2, name: "beta", tasks: 2 },
            { projectId: 3, name: "gamma", tasks: 1 },
          ]);

          // A task's primary key changes with its project: delete of 4, then upsert of 40.
          // Without the delete, beta would keep 2 tasks.
          yield* query(`UPDATE ${tasksTable} SET id = 40, project_id = 1 WHERE id = 4`);
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 3 },
            { projectId: 2, name: "beta", tasks: 1 },
            { projectId: 3, name: "gamma", tasks: 1 },
          ]);

          // A parent's primary key changes. Its task no longer joins until it follows.
          yield* query(`UPDATE ${projectsTable} SET id = 10 WHERE id = 3`);
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 3 },
            { projectId: 2, name: "beta", tasks: 1 },
          ]);
          yield* query(`UPDATE ${tasksTable} SET project_id = 10 WHERE id = 5`);
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 3 },
            { projectId: 2, name: "beta", tasks: 1 },
            { projectId: 10, name: "gamma", tasks: 1 },
          ]);

          // A delete under DEFAULT replica identity carries only the key.
          yield* query(`DELETE FROM ${tasksTable} WHERE id = 1`);
          yield* expectCounts([
            { projectId: 1, name: "alpha", tasks: 2 },
            { projectId: 2, name: "beta", tasks: 1 },
            { projectId: 10, name: "gamma", tasks: 1 },
          ]);

          // TRUNCATE: reset, then a second generation's snapshot of both tables.
          yield* query(`TRUNCATE ${tasksTable}`);
          yield* stored.pipe(
            Effect.repeat({
              until: (items) =>
                // The second generation's snapshot ends after the TRUNCATE's reset.
                Array.some(
                  items,
                  (item, index) =>
                    item.headers.control === "snapshot-end" &&
                    Array.some(
                      items.slice(0, index),
                      (before) => before.headers.control === "reset",
                    ),
                ),
              schedule: Schedule.spaced("20 millis"),
            }),
            Effect.timeout("20 seconds"),
          );
          yield* expectCounts([]);
          yield* query(`INSERT INTO ${tasksTable} VALUES (6, 2, 'f')`);
          yield* expectCounts([{ projectId: 2, name: "beta", tasks: 1 }]);

          // The input holds frontier rows, which the View skips because it does not name them.
          const items = yield* stored;
          const controls = Array.filter(items, (item) => item.headers.control !== undefined);
          const frontiers = Array.filter(items, (item) => item.type === "frontier");

          expect(Array.map(controls, (item) => item.headers.control)).toEqual([
            "snapshot-start",
            "snapshot-end",
            "reset",
            "snapshot-start",
            "snapshot-end",
          ]);
          // One for each snapshot, and one for each commit except the TRUNCATE, whose reset stands alone.
          expect(frontiers).toHaveLength(2 + 5 + 1);
          expect(Array.last(items).pipe(Option.map((item) => item.type))).toEqual(
            Option.some("frontier"),
          );

          const frontier = yield* Schema.decodeUnknownEffect(Frontier.Row)(
            Option.getOrThrow(Array.last(frontiers)).value,
          );

          expect(frontier).toMatchObject({
            stream: slot,
            offset: expect.stringMatching(/^[0-9a-f]{16}$/),
          });
        }).pipe(Effect.scoped, Effect.timeout("90 seconds")),
      );
    } finally {
      await runtime.dispose();
      await clean();
      await sql.end();
    }
  },
  120000,
);
