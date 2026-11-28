import { expect, test } from "bun:test";
import { Client } from "pg";
import { CheckpointStore, Projection } from "@streamsy/projection";
import { MemoryStorage, StreamAddress } from "@streamsy/core";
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
  Stream,
  SubscriptionRef,
} from "effect";
import { PostgresCdc } from "../../src/cdc.ts";
import { projectCounts } from "../../examples/project-counts.ts";

const sourceUrl = process.env.PGCDC_URL;

for (const layout of ["publication", "table"] as const) {
  test.skipIf(!sourceUrl)(
    `published Projection aggregates real ${layout} CDC inserts, updates, deletes and key moves`,
    async () => {
      const url = new URL(sourceUrl ?? "postgres://unused");

      if (url.hostname !== "127.0.0.1" || url.port !== "54339" || url.pathname !== "/streamsy")
        throw new Error("Only package Postgres on 127.0.0.1:54339/streamsy is allowed");
      const sql = new Client({ connectionString: sourceUrl });
      await sql.connect();
      const publication = "slice3_counts_publication";
      const slot = "slice3_counts_slot";
      const name = "slice3_count_projects";

      const config = {
        url: url.toString(),
        publication,
        slot,
        layout,
        tables: [{ name }],
        pageSize: 1,
      };

      const example = projectCounts(
        layout === "table" ? `pg.public.${name}` : `pg.${publication}`,
        name,
      );

      const storage = MemoryStorage.layerProtocol();

      const runtime = ManagedRuntime.make(
        Layer.merge(
          PostgresCdc.layer(config),
          Layer.merge(CheckpointStore.layer, Protocol.bind(storage, example.streams)),
        ).pipe(Layer.provideMerge(storage)),
      );

      const streamId = layout === "table" ? `pg.public.${name}` : `pg.${publication}`;
      const projection = example.projection.at({});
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
            const cdc = yield* PostgresCdc;

            const result = Option.getOrThrow(
              yield* SubscriptionRef.changes(cdc.status).pipe(
                Stream.filter(
                  (status) => status.phase === "streaming" || status.phase === "failed",
                ),
                Stream.runHead,
              ),
            );

            if (result.phase === "failed") throw new Error(result.error);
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
        expect((await runtime.runPromise(Projection.read(projection))).state.rows).toEqual({
          "1": { id: 1, status: "closed" },
          "30": { id: 30, status: "closed" },
        });
        await write(`TRUNCATE ${name}`, 1);

        if (layout === "publication") {
          // Publication TRUNCATE completes a recovery bracket before the next aggregate check.
          await runtime.runPromise(
            Streams.collect(address).pipe(
              Effect.repeat({
                while: (result) =>
                  !Array.some(
                    result.items,
                    (item) =>
                      Schema.is(
                        Schema.Struct({
                          headers: Schema.Struct({
                            control: Schema.Literal("snapshot-end"),
                            offset: Schema.String,
                          }),
                        }),
                      )(item) && item.headers.offset.startsWith("000002-"),
                  ),
                schedule: Schedule.spaced("20 millis"),
              }),
              Effect.timeout("20 seconds"),
            ),
          );
        }

        await check({});
      } finally {
        await runtime.dispose();
        await clean();
        await sql.end();
      }
    },
  );
}
