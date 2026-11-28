/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- The test provides its own SQL pool. */
/* oxlint-disable effecttsgo/global-console -- The test prints what each type gives on both paths. */
/* oxlint-disable effecttsgo/prefer-schema-over-json -- The printed findings are JSON. */
// The row-type test of design.md "Row values": the same row through the snapshot copy
// and through binary pgoutput must give the same JSON, column by column.
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { Client } from "pg";
import { PgClient } from "@effect/sql-pg";
import { Streamsy } from "@streamsy/core";
import { Array, Effect, Layer, Option, Redacted, Result, Schema, Stream } from "effect";
import { adminLayer, PgAdmin } from "../../src/admin.ts";
import { decodeTuple, encodeValue, jsonRow, relationTypes } from "../../src/changes.ts";
import { resolve, type ColumnTypes, type PgRow, type Table } from "../../src/options.ts";
import { makeFeed } from "../../src/replication.ts";
import { SnapshotCopy, snapshotLayer } from "../../src/snapshot.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const url = logicalUrl;

const publication = "row_types_publication";

const slot = "row_types_slot";

const table = "row_types";

const integration = describe.skipIf(!url);

class RowTypes extends Streamsy.state<RowTypes>()("PostgresCdcTest/RowTypes", "pg/row-types", {
  params: {},
  collections: { row_types: { schema: Schema.Struct({ id: Schema.String }), key: "id" } },
}) {}

/** Each column, its literal, and the JSON both paths must give. `fails` is a value with no JSON form. */
const columns = [
  ["id", "int8 PRIMARY KEY", "1", { json: "1" }],
  ["i2", "int2", "7", { json: 7 }],
  ["i4", "int4", "-42", { json: -42 }],
  ["f", "float8", "1.5", { json: 1.5 }],
  ["ok", "bool", "true", { json: true }],
  ["tx", "text", "'hi'", { json: "hi" }],
  [
    "u",
    "uuid",
    "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
    { json: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" },
  ],
  ["j", "json", `'{"a":1}'`, { json: { a: 1 } }],
  ["jb", "jsonb", `'{"b":[1,2]}'`, { json: { b: [1, 2] } }],
  ["arr", "int4[]", "'{1,2,3}'", { json: [1, 2, 3] }],
  ["big", "int8", "9007199254740993", { json: "9007199254740993" }],
  ["n", "numeric", "12345678901234567890.123", { json: "12345678901234567890.123" }],
  ["ts", "timestamptz", "'2026-11-27 10:00:00+00'", { json: "2026-11-27T10:00:00.000Z" }],
  ["tsn", "timestamp", "'2026-11-27 10:00:00'", { json: "2026-11-27T10:00:00.000Z" }],
  ["d", "date", "'2026-11-27'", { json: "2026-11-27" }],
  ["tm", "time", "'10:11:12'", { json: "10:11:12" }],
  ["tm_frac", "time", "'10:11:12.0405'", { json: "10:11:12.0405" }],
  ["iv", "interval", "'1 day 2 hours'", { json: "P1DT2H" }],
  [
    "iv_neg",
    "interval",
    "'-1 year -2 months -3 days -04:05:06.5'",
    { json: "P-1Y-2M-3DT-4H-5M-6.5S" },
  ],
  ["iv_mixed", "interval", "'1 year -1 day 00:00:01.25'", { json: "P1Y-1DT1.25S" }],
  ["b", "bytea", "'\\xdeadbeef'", { json: "3q2+7w==" }],
  ["b_empty", "bytea", "''", { json: "" }],
  // Not in the design table. PgTypes prints the zone as +HH:MM, where Postgres prints +HH.
  ["ttz", "timetz", "'10:11:12+02'", { json: "10:11:12+02:00" }],
  // Not in the design table. PgTypes decodes the elements to bigint, objects and bytes,
  // which are not JSON, so a row with these columns fails RowDecodeFailed.
  ["tm_arr", "time[]", "ARRAY['10:11:12'::time]", { fails: true }],
  ["iv_arr", "interval[]", "ARRAY['1 day'::interval]", { fails: true }],
  ["b_arr", "bytea[]", "ARRAY['\\xdeadbeef'::bytea]", { fails: true }],
] as const;

const Printed = Schema.Struct({
  tm: Schema.String,
  tm_frac: Schema.String,
  iv: Schema.String,
  iv_neg: Schema.String,
  iv_mixed: Schema.String,
});

/** The JSON of one column, or the failure message. */
const encodeColumn = (types: ColumnTypes, row: PgRow, column: string) =>
  Result.match(encodeValue(types[column] ?? 0, row[column]), {
    onSuccess: (json) => ({ json }),
    onFailure: (message) => ({ failure: message }),
  });

integration("row types through the snapshot and the live path", () => {
  const sql = new Client({ connectionString: url });

  const resolved = resolve({
    url: Redacted.make(url ?? ""),
    publication,
    slot,
    output: RowTypes.at({}),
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
    await sql.query(
      `CREATE TABLE ${table} (${Array.join(
        Array.map(columns, ([name, type]) => `${name} ${type}`),
        ", ",
      )})`,
    );
    await sql.query(`ALTER TABLE ${table} REPLICA IDENTITY FULL`);
    await sql.query(
      `INSERT INTO ${table} VALUES (${Array.join(
        Array.map(columns, ([, , literal]) => literal),
        ", ",
      )})`,
    );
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

  it("snapshot and live JSON agree on every column, and match the documented forms", async () => {
    const feed = makeFeed(resolved);

    const { snapshot, live, inspected } = await Effect.runPromise(
      Effect.scoped(
        Effect.gen(function* () {
          const inspection = yield* (yield* PgAdmin).inspect;
          const tables: ReadonlyArray<Table> = inspection.tables;
          const exported = yield* feed.exportSnapshot;
          let row: PgRow | undefined;

          yield* (yield* SnapshotCopy).copy(exported, tables, (_table, rows) =>
            Effect.sync(() => {
              row = rows[0];
            }),
          );

          const session = yield* feed.connect(exported.lsn);
          yield* Effect.promise(() => sql.query(`UPDATE ${table} SET id = id WHERE id = 1`));

          const update = yield* session.events.pipe(
            Stream.filter((message) => message.tag === "update"),
            Stream.runHead,
          );

          if (row === undefined || Option.isNone(update) || update.value.tag !== "update")
            return yield* Effect.die(new Error("no snapshot row or no live update"));
          const message = update.value;
          const [first] = tables;

          if (first === undefined) return yield* Effect.die(new Error("no inspected table"));

          return {
            snapshot: row,
            inspected: first,
            live: {
              types: relationTypes(message.relation),
              new: yield* decodeTuple(first, message.relation, message.new),
              old: yield* decodeTuple(first, message.relation, message.old ?? {}),
            },
          };
        }).pipe(Effect.timeout("20 seconds")),
      ).pipe(
        Effect.provide(
          Layer.mergeAll(adminLayer(resolved), snapshotLayer(resolved)).pipe(
            Layer.provide(PgClient.layer({ url: resolved.url })),
          ),
        ),
      ),
    );

    // The type OIDs from pg_attribute are the relation message's OIDs.
    expect(inspected.types).toEqual(live.types);

    const findings = Array.map(columns, ([name, type, , expected]) => ({
      name,
      type,
      expected,
      snapshot: encodeColumn(inspected.types, snapshot, name),
      liveNew: encodeColumn(live.types, live.new, name),
      liveOld: encodeColumn(live.types, live.old, name),
    }));

    for (const finding of findings)
      console.log(
        `row type ${finding.type} (${finding.name}): snapshot ${JSON.stringify(finding.snapshot)}, live ${JSON.stringify(finding.liveNew)}`,
      );

    for (const { name, expected, snapshot: fromSnapshot, liveNew, liveOld } of findings) {
      expect(liveNew, `${name}: live new tuple equals snapshot`).toEqual(fromSnapshot);
      expect(liveOld, `${name}: live old tuple equals snapshot`).toEqual(fromSnapshot);

      if ("fails" in expected)
        expect("failure" in fromSnapshot, `${name}: has no JSON form`).toBe(true);
      else expect(fromSnapshot, `${name}: documented JSON form`).toEqual({ json: expected.json });
    }

    // The connector meets the first such column as RowDecodeFailed, on either path.
    for (const [types, row] of [
      [inspected.types, snapshot],
      [live.types, live.new],
    ] as const)
      expect(
        await Effect.runPromise(jsonRow(inspected, row, types).pipe(Effect.flip)),
      ).toMatchObject({
        _tag: "RowDecodeFailed",
        table: `public.${table}`,
        column: "tm_arr",
      });

    // time and interval match what Postgres prints: time as text, interval with IntervalStyle iso_8601.
    await sql.query("SET intervalstyle = iso_8601");

    const text = Schema.decodeUnknownSync(Printed)(
      (
        await sql.query(
          `SELECT tm::text, tm_frac::text, iv::text, iv_neg::text, iv_mixed::text FROM ${table}`,
        )
      ).rows[0],
    );

    for (const name of ["tm", "tm_frac", "iv", "iv_neg", "iv_mixed"] as const)
      expect(encodeColumn(inspected.types, snapshot, name), `${name}: Postgres text`).toEqual({
        json: text[name],
      });
  });
});
