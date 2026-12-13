import { expect, layer } from "@effect/vitest";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Effect, Option, Record, Schema, Stream, String as Str } from "effect";
import { Streamsy } from "@streamsy/core";
import { SqlClient } from "effect/sql";
import { SqlStorage } from "@streamsy/storage";
import { BunStorage } from "@streamsy/storage/bun";
import { currentMarks, currentRecords } from "./support/owner-parts.ts";

class Notes extends Streamsy.json<Notes>()("SqlTransforms/Notes", "notes", {
  schema: Schema.String,
}) {}

const group = Streamsy.group(Notes);

/** Streams, owner records and projection marks, each written and read back. */
const roundTrip = Effect.gen(function* () {
  const notes = (yield* Notes).singleton;
  yield* notes.create();
  yield* notes.append(["hello"]);
  expect((yield* notes.head()).closed).toBe(false);
  expect((yield* Stream.runCollect(notes.read()))[0]?.items).toEqual(["hello"]);

  const records = yield* currentRecords;
  yield* records.write("app/key", "value");
  expect(yield* records.read("app/key")).toEqual(Option.some("value"));

  const marks = yield* currentMarks;
  yield* marks.mark("projection", ["a"]).pipe(Effect.orDie);
  const mark = (yield* marks.read("projection", ["a"])).get("a");
  expect(mark?.seq).toBe(1);
  expect(mark?.dueAt).toBe(0);
});

// An app's SqlClient options apply to the app's own queries. Streamsy reads and writes
// its own tables with its own column names, whatever the client transforms.
const hosts = {
  "transformResultNames: snakeToCamel": BunStorage.layer(group, {
    client: { filename: ":memory:", transformResultNames: Str.snakeToCamel },
  }),
  "transformQueryNames + transformResultNames": BunStorage.layer(group, {
    client: {
      filename: ":memory:",
      transformQueryNames: Str.camelToSnake,
      transformResultNames: Str.snakeToCamel,
    },
  }),
  "transformQueryNames: snakeToCamel": BunStorage.layer(group, {
    client: { filename: ":memory:", transformQueryNames: Str.snakeToCamel },
  }),
  "SqlStorage with transformResultNames": SqlStorage.layer(group, {
    client: SqliteClient.make({ filename: ":memory:", transformResultNames: Str.snakeToCamel }),
  }),
};

for (const [name, host] of Record.toEntries(hosts))
  layer(host)((it) => {
    it.effect(`SQL storage ignores the client's name transforms (${name})`, () => roundTrip);
  });

layer(hosts["transformResultNames: snakeToCamel"])((it) => {
  it.effect("the exposed client keeps the app's transforms", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const named = yield* sql<{ readonly someColumn: number }>`SELECT 1 AS some_column`;
      expect(named).toEqual([{ someColumn: 1 }]);
    }),
  );
});

layer(BunStorage.layer(group, { client: { filename: ":memory:" } }))((it) => {
  it.effect("SQL storage reads its rows as numbers when the fiber sets SafeIntegers", () =>
    Effect.gen(function* () {
      yield* roundTrip;
      const sql = yield* SqlClient.SqlClient;
      // The app's own queries still see bigints.
      expect(yield* sql<{ readonly n: bigint }>`SELECT 1 AS n`).toEqual([{ n: 1n }]);
    }).pipe(Effect.provideService(SqlClient.SafeIntegers, true)),
  );
});
