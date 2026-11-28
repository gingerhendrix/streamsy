/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- The test provides its own SQL pool. */
/* oxlint-disable effecttsgo/new-promise -- The test waits for pg-logical-replication's callbacks. */
/* oxlint-disable effecttsgo/global-timers -- The wait for the live messages has a deadline. */
// The check that batch 4 of the design starts with: pgoutput with `binary 'true'`
// through pg-logical-replication delivers raw bytes, and PgTypes decodes them to the
// values the snapshot path gives, for the 17 columns of probe E.
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { Client } from "pg";
import { PgClient, PgTypes } from "@effect/sql-pg";
import { Array, Effect, Layer, Option, Record, Redacted, Result } from "effect";
import { LogicalReplicationService, type Pgoutput } from "pg-logical-replication";
import { resolve, type PgRow } from "../../src/options.ts";
import { BinaryPgoutputPlugin, makeFeed } from "../../src/replication.ts";
import { SnapshotCopy, snapshotLayer } from "../../src/snapshot.ts";
import { output, projects } from "../support/fixtures.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const url = logicalUrl;

const publication = "binary_check_publication";

const slot = "binary_check_slot";

const table = "binary_check";

const integration = describe.skipIf(!url);

/** The columns of probe E, with the probe's values. */
const columns = `id int8 PRIMARY KEY, n numeric, ts timestamptz, d date, tsn timestamp, j json, jb jsonb,
  b bytea, arr int4[], ok bool, u uuid, f float8, tx text, i2 int2, tm time, iv interval, big int8`;

const values = (
  id: number,
) => `(${id}, 12345678901234567890.123, '2026-11-27 10:00:00+00', '2026-11-27',
  '2026-11-27 10:00:00', '{"a":1}', '{"b":[1,2]}', '\\xdeadbeef', '{1,2,3}', true,
  'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.5, 'hi', 7, '10:11:12', '1 day 2 hours', 9007199254740993)`;

/** Bytes compare by content whatever their class. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters, anti-slop/no-unknown-returns -- Driver values are the data under test.
const comparable = (value: unknown): unknown =>
  value instanceof Uint8Array ? { bytes: globalThis.Array.from(value) } : value;

const decodeTuple = (relation: Pgoutput.MessageRelation, tuple: PgRow) => {
  const decoded: Array<readonly [string, unknown]> = [];

  for (const column of relation.columns) {
    const raw = tuple[column.name];

    // The library keeps a binary value as the raw bytes of the frame.
    if (!(raw instanceof Uint8Array))
      throw new Error(`column ${column.name} did not arrive as raw bytes`);
    decoded.push([
      column.name,
      comparable(Result.getOrThrow(PgTypes.decode(raw, column.typeOid, 1))),
    ]);
  }

  return Record.fromEntries(decoded);
};

integration("binary pgoutput through pg-logical-replication", () => {
  const sql = new Client({ connectionString: url });

  const resolved = resolve({
    url: Redacted.make(url ?? ""),
    publication,
    slot,
    output,
    tables: { projects: { table } },
  });

  beforeAll(async () => {
    assertLogicalUrl(new URL(url ?? ""));
    sql.on("error", () => {});
    await sql.connect();
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query(`DROP TABLE IF EXISTS ${table}`);
    await sql.query(`CREATE TABLE ${table} (${columns})`);
    await sql.query(`ALTER TABLE ${table} REPLICA IDENTITY FULL`);
    await sql.query(`INSERT INTO ${table} VALUES ${values(1)}`);
    await sql.query(`CREATE PUBLICATION ${publication} FOR TABLE ${table}`);
  });

  afterAll(async () => {
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query(`DROP TABLE IF EXISTS ${table}`);
    await sql.end();
  });

  it("delivers raw bytes that PgTypes decodes to the snapshot values on all 17 columns", async () => {
    // The snapshot path: the exported snapshot copied through @effect/sql-pg.
    const { lsn, snapshotRow } = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const exported = yield* makeFeed(resolved).exportSnapshot;
          let row: PgRow | undefined;

          yield* (yield* SnapshotCopy).copy(
            exported,
            [{ ...projects, schema: "public", name: table, key: "id" }],
            (_table, rows) =>
              Effect.sync(() => {
                row = rows[0];
              }),
          );

          return { lsn: exported.lsn, snapshotRow: row };
        }),
      ).pipe(
        Effect.provide(
          snapshotLayer(resolved).pipe(Layer.provide(PgClient.layer({ url: resolved.url }))),
        ),
      ),
    );

    if (snapshotRow === undefined) throw new Error("the snapshot copied no row");
    const snapshot = Record.map(snapshotRow, comparable);

    // The live path: one insert, one update under REPLICA IDENTITY FULL, one delete.
    const service = new LogicalReplicationService(
      { connectionString: url },
      { acknowledge: { auto: false, timeoutSeconds: 0 }, flowControl: { enabled: true } },
    );

    const plugin = new BinaryPgoutputPlugin({ protoVersion: 1, publicationNames: [publication] });
    const messages: Pgoutput.Message[] = [];

    const done = new Promise<void>((resolveDone) => {
      service.on("data", (_lsn: string, message: Pgoutput.Message) => {
        messages.push(message);

        if (message.tag === "delete") resolveDone();
      });
    });

    service.on("error", () => {});
    void service.subscribe(plugin, slot, lsn).catch(() => {});

    await sql.query(`INSERT INTO ${table} VALUES ${values(2)}`);
    await sql.query(`UPDATE ${table} SET tx = tx WHERE id = 2`);
    await sql.query(`DELETE FROM ${table} WHERE id = 2`);

    await Promise.race([
      done,
      new Promise((_, reject) => setTimeout(() => reject(new Error("no delete in 20 s")), 20000)),
    ]);
    await service.destroy();

    const find = (tag: Pgoutput.Message["tag"]) =>
      Option.getOrUndefined(Array.findFirst(messages, (message) => message.tag === tag));

    const insert = find("insert");
    const update = find("update");
    const remove = find("delete");

    if (insert?.tag !== "insert" || update?.tag !== "update" || remove?.tag !== "delete")
      throw new Error(
        `missing messages: ${Array.join(
          Array.map(messages, (m) => m.tag),
          ", ",
        )}`,
      );

    expect(update.old).not.toBeNull();
    expect(remove.old).not.toBeNull();

    const expected = { ...snapshot, id: 2n };
    expect(Record.keys(snapshot)).toHaveLength(17);

    for (const [label, tuple] of [
      ["insert new", insert.new],
      ["update old", update.old ?? {}],
      ["update new", update.new],
      ["delete old", remove.old ?? {}],
    ] as const)
      expect(decodeTuple(insert.relation, tuple), label).toEqual(expected);
  });
});
