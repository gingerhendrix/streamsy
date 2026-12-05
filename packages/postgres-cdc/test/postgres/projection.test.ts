/* oxlint-disable effecttsgo/async-function -- pg owns the database fixture. */
import { expect, it } from "@effect/vitest";
import { Client } from "pg";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { DurableState, MemoryStorage, StreamAddress, Streamsy } from "@streamsy/core";
import { Protocol, Streams } from "@streamsy/core/protocol";
import {
  Record,
  Array,
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Schedule,
  Schema,
  Redacted,
  Stream,
} from "effect";
import { PostgresCdc } from "../../src/index.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const Project = Schema.Struct({ id: Schema.Int, status: Schema.String });

const Counts = Schema.Struct({
  rows: Schema.Record(Schema.String, Project),
  snapshot: Schema.NullOr(Schema.Array(Schema.String)),
  byStatus: Schema.Record(Schema.String, Schema.Int),
});

const publication = "slice3_counts_publication";

/** A literal template, so the types see the singleton stream that the runtime builds. */
const streamId = `pg/${publication}` as const;

/** A Projection that counts projects by status. Projects is the connector's output declaration. */
const projectCounts = (collection = "projects") => {
  class Projects extends Streamsy.state<Projects>()(`Example/Projects/${streamId}`, streamId, {
    params: {},
    collections: { [collection]: { schema: Project, key: "id" } },
  }) {}

  const projection = Projection.fold({
    id: `project-counts:${streamId}:${collection}`,
    inputs: { source: Projects },
    state: { schema: Counts, initial: { rows: {}, snapshot: null, byStatus: {} } },
    fold: (state, { item }) => {
      // Keep rows as well as counts: DEFAULT deletes carry just a key, and key moves
      // arrive as delete + upsert. Stock materialization also handles recovery brackets.
      const next = DurableState.materialize(
        {
          rows: { [collection]: new Map(Record.toEntries(state.rows)) },
          snapshot: state.snapshot === null ? undefined : new Set(state.snapshot),
        },
        [item],
      );

      const rows = Record.fromEntries(next.rows[collection] ?? []);
      const counts = new Map<string, number>();

      for (const row of Record.values(rows))
        counts.set(row.status, (counts.get(row.status) ?? 0) + 1);

      return {
        rows,
        snapshot: next.snapshot === undefined ? null : [...next.snapshot],
        byStatus: Record.fromEntries(counts),
      };
    },
  });

  return { Projects, projection, streams: Streamsy.group(Projects) };
};

const sourceUrl = logicalUrl;

it.skipIf(!sourceUrl)(
  "published Projection aggregates real publication CDC inserts, updates, deletes and key moves",
  async () => {
    const url = new URL(sourceUrl ?? "postgres://unused");
    assertLogicalUrl(url);
    const sql = new Client({ connectionString: sourceUrl });
    await sql.connect();
    const slot = "slice3_counts_slot";
    const name = "slice3_count_projects";

    const example = projectCounts(name);

    const options = {
      url: Redacted.make(url.toString()),
      publication,
      slot,
      output: example.Projects.address(),
      pageSize: 1,
    };

    const storage = MemoryStorage.layerProtocol();

    const runtime = ManagedRuntime.make(
      PostgresCdc.layer(options).pipe(
        Layer.provideMerge(
          Layer.merge(
            CheckpointStore.layer,
            Protocol.bind(storage, Streamsy.group(example.Projects, PostgresCdc.Slots)),
          ),
        ),
        Layer.provideMerge(storage),
      ),
    );

    const projection = example.projection.singleton;
    const address = StreamAddress.json(streamId, { schema: Schema.Json });

    const clean = async () => {
      await sql.query(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
        [slot],
      );
      await sql.query(`DROP PUBLICATION IF EXISTS ${publication}; DROP TABLE IF EXISTS ${name}`);
    };

    const check = async (expected: Record<string, number>) => {
      const progress = await runtime.runPromise(Projection.run(projection));
      expect(progress.state.byStatus).toEqual(expected);

      const rows = (
        await sql.query(
          `SELECT status, count(*)::int AS count FROM ${name} GROUP BY status ORDER BY status`,
        )
      ).rows;

      expect(progress.state.byStatus).toEqual(
        Record.fromEntries(Array.map(rows, (row) => [row.status, row.count])),
      );
      // A second run reads the checkpoint rather than counting the same rows again.
      expect((await runtime.runPromise(Projection.run(projection))).state.byStatus).toEqual(
        expected,
      );
    };

    let count = 0;

    const write = async (query: string, addedEvents: number) => {
      await sql.query(query);
      count += addedEvents;
      await runtime.runPromise(
        Streams.collect(address).pipe(
          Effect.repeat({
            while: (result) => result.items.length < count,
            schedule: Schedule.spaced("20 millis"),
          }),
          Effect.timeout("20 seconds"),
        ),
      );
    };

    try {
      await clean();
      await sql.query(
        `CREATE TABLE ${name} (id int primary key, status text NOT NULL); INSERT INTO ${name} VALUES (1, 'open'), (2, 'closed'); CREATE PUBLICATION ${publication} FOR TABLE ${name}`,
      );
      await runtime.runPromise(
        Effect.gen(function* () {
          const cdc = yield* PostgresCdc.Service;

          const result = Option.getOrThrow(
            yield* cdc.changes.pipe(
              Stream.filter((status) => status.state === "streaming" || status.state === "failed"),
              Stream.runHead,
            ),
          );

          if (result.state === "failed") throw new Error(Option.getOrThrow(result.failure).message);
        }).pipe(Effect.timeout("20 seconds")),
      );
      count = (await runtime.runPromise(Streams.collect(address))).items.length;
      await check({ open: 1, closed: 1 });
      await write(`INSERT INTO ${name} VALUES (3, 'open')`, 1);
      await check({ open: 2, closed: 1 });
      await write(`UPDATE ${name} SET status = 'closed' WHERE id = 1`, 1);
      await check({ open: 1, closed: 2 });
      await write(`DELETE FROM ${name} WHERE id = 2`, 1);
      await check({ open: 1, closed: 1 });
      await write(`UPDATE ${name} SET id = 30, status = 'closed' WHERE id = 3`, 2);
      await check({ closed: 2 });
      expect((await runtime.runPromise(Projection.saved(projection))).state.rows).toEqual({
        "1": { id: 1, status: "closed" },
        "30": { id: 30, status: "closed" },
      });
      await write(`TRUNCATE ${name}`, 1);

      // Publication TRUNCATE completes a recovery bracket before the next aggregate check.
      await runtime.runPromise(
        Streams.collect(address).pipe(
          Effect.repeat({
            while: (result) =>
              // The second generation's snapshot ends after the TRUNCATE's reset.
              !Array.some(
                result.items,
                (item, index) =>
                  Schema.is(
                    Schema.Struct({
                      headers: Schema.Struct({ control: Schema.Literal("snapshot-end") }),
                    }),
                  )(item) &&
                  Array.some(
                    result.items.slice(0, index),
                    Schema.is(
                      Schema.Struct({
                        headers: Schema.Struct({ control: Schema.Literal("reset") }),
                      }),
                    ),
                  ),
              ),
            schedule: Schedule.spaced("20 millis"),
          }),
          Effect.timeout("20 seconds"),
        ),
      );

      await check({});
    } finally {
      await runtime.dispose();
      await clean();
      await sql.end();
    }
  },
);
