/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/prefer-schema-over-json -- Failure messages print the status as JSON. */
// design.md "Changes": a live change's headers.txid is the transaction's xid as an
// unsigned decimal string, which an application reads with pg_current_xact_id()::xid::text.
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { Client } from "pg";
import { MemoryStorage, StreamAddress, Streamsy, Frontier } from "@streamsy/core";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import { Effect, Layer, ManagedRuntime, Option, Redacted, Schedule, Schema, Stream } from "effect";
import { PostgresCdc } from "../../src/index.ts";
import { lsnHex } from "../../src/position.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const url = logicalUrl;

const publication = "txid_publication";

const slot = "txid_slot";

const table = "txid_items";

const integration = describe.skipIf(!url);

const Item = Schema.Struct({ id: Schema.Int, name: Schema.String });

class TxidDb extends Streamsy.state<TxidDb>()("PostgresCdcTest/TxidDb", "pg/txid", {
  collections: { txid_items: { schema: Item, key: "id" }, frontier: Frontier.collection },
}) {}

const rawAddress = StreamAddress.json(TxidDb.address().id, { schema: Schema.Json });

const WireItem = Schema.Struct({
  type: Schema.optionalKey(Schema.String),
  key: Schema.optionalKey(Schema.String),
  value: Schema.optionalKey(Schema.Json),
  headers: Schema.Struct({
    txid: Schema.optionalKey(Schema.String),
    offset: Schema.optionalKey(Schema.String),
  }),
});

integration("transaction ids and frontier rows from a real Postgres commit", () => {
  const sql = new Client({ connectionString: url });

  const runtime = ManagedRuntime.make(
    PostgresCdc.layer({
      url: Redacted.make(url ?? ""),
      publication,
      slot,
      output: TxidDb.address(),
    }).pipe(Layer.provideMerge(MemoryStorage.layer(Streamsy.group(TxidDb, PostgresCdc.Slots)))),
  );

  beforeAll(async () => {
    assertLogicalUrl(new URL(url ?? ""));
    sql.on("error", () => {});
    await sql.connect();
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query(`DROP TABLE IF EXISTS ${table}`);
    await sql.query(`CREATE TABLE ${table} (id int PRIMARY KEY, name text NOT NULL)`);
    await sql.query(`CREATE PUBLICATION ${publication} FOR TABLE ${table}`);
  });

  afterAll(async () => {
    await runtime.dispose();
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query(`DROP TABLE IF EXISTS ${table}`);
    await sql.end();
  });

  it("headers.txid equals pg_current_xact_id()::xid::text, and the commit ends with its frontier row", async () => {
    await runtime.runPromise(
      Effect.gen(function* () {
        const cdc = yield* PostgresCdc.Service;

        const status = yield* cdc.changes.pipe(
          Stream.filter((value) => value.state === "streaming" || value.state === "failed"),
          Stream.runHead,
        );

        if (Option.isNone(status) || status.value.state === "failed")
          throw new Error(JSON.stringify(status));
      }).pipe(Effect.timeout("20 seconds")),
    );

    await sql.query("BEGIN");
    await sql.query(`INSERT INTO ${table} VALUES (1, 'one'), (2, 'two')`);

    const { xid } = Schema.decodeUnknownSync(Schema.Struct({ xid: Schema.String }))(
      (await sql.query("SELECT pg_current_xact_id()::xid::text AS xid")).rows[0],
    );

    await sql.query("COMMIT");

    const { lsn: after } = Schema.decodeUnknownSync(Schema.Struct({ lsn: Schema.String }))(
      (await sql.query("SELECT pg_current_wal_insert_lsn()::text AS lsn")).rows[0],
    );

    // An empty snapshot: start, its frontier row and end. Then the commit: two rows and its frontier row.
    const items = await runtime.runPromise(
      Effect.gen(function* () {
        const db = (yield* TxidDb).singleton;

        return yield* Streams.collect(rawAddress).pipe(
          Effect.provideService(StreamsReader, db.wire),
          Effect.map((result) => result.items),
          Effect.flatMap(Schema.decodeUnknownEffect(Schema.Array(WireItem))),
          Effect.repeat({
            until: (current) => current.length >= 6,
            schedule: Schedule.spaced("100 millis"),
          }),
        );
      }).pipe(Effect.timeout("20 seconds")),
    );

    const [, snapshotFrontier, , first, second, frontier] = items;
    expect(xid).toMatch(/^[0-9]+$/);
    expect(first).toMatchObject({ type: table, key: "1", headers: { txid: xid } });
    expect(second).toMatchObject({ type: table, key: "2", headers: { txid: xid } });

    expect(snapshotFrontier).toMatchObject({ type: "frontier", key: slot });
    expect(frontier).toMatchObject({ type: "frontier", key: slot, value: { stream: slot } });

    // The frontier row has the commit's source position as its txid, and no offset header.
    // Its row offset is the commit end LSN: after the snapshot's consistent point,
    // and at or before the insert LSN read after COMMIT.
    expect(frontier?.headers.txid).toMatch(/^[0-9a-f]{6}-[0-9a-f]{16}-1-[0-9a-f]{8}$/);
    expect(frontier?.headers).not.toHaveProperty("offset");
    const { offset } = Schema.decodeUnknownSync(Frontier.Row)(frontier?.value);
    const { offset: start } = Schema.decodeUnknownSync(Frontier.Row)(snapshotFrontier?.value);
    expect(offset).toMatch(/^[0-9a-f]{16}$/);
    expect(offset > start).toBe(true);
    expect(offset <= lsnHex(after)).toBe(true);
  });
});
