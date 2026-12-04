import { Database } from "bun:sqlite";
import { expect, test } from "vitest";
import { Schema } from "effect";
import { isSqliteBusy } from "../src/sqlite-busy.ts";

// bun:sqlite reports extended result codes. Two processes that open a fresh WAL
// file at once can get SQLITE_BUSY_RECOVERY (261), "database is locked". Every
// busy or locked variant must be retryable, or the open fails at once.
const busy = [
  { code: "SQLITE_BUSY", errno: 5 },
  { code: "SQLITE_LOCKED", errno: 6 },
  { code: "SQLITE_BUSY_RECOVERY", errno: 261 },
  { code: "SQLITE_LOCKED_SHAREDCACHE", errno: 262 },
  { code: "SQLITE_BUSY_SNAPSHOT", errno: 517 },
  { code: "SQLITE_LOCKED_VTAB", errno: 518 },
  { code: "SQLITE_BUSY_TIMEOUT", errno: 773 },
];

test.each(busy)("$code ($errno) is busy", (error) => {
  expect(isSqliteBusy(error)).toBe(true);
  expect(isSqliteBusy({ code: error.code })).toBe(true);
  expect(isSqliteBusy({ errno: error.errno })).toBe(true);
});

test.each([
  { code: "SQLITE_CONSTRAINT_PRIMARYKEY", errno: 1555 },
  { code: "SQLITE_CANTOPEN", errno: 14 },
  { code: "SQLITE_IOERR_SHORT_READ", errno: 522 },
  { code: "SQLITE_READONLY_RECOVERY", errno: 264 },
  { code: "SQLITE_BUSYNESS" },
  {},
])("$code ($errno) is not busy", (error) => {
  expect(isSqliteBusy(error)).toBe(false);
});

test("a native extended-code error keeps its code and is not busy", () => {
  const database = new Database(":memory:");
  database.run("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  database.run("INSERT INTO t VALUES (1)");
  let caught: unknown;

  try {
    database.run("INSERT INTO t VALUES (1)");
  } catch (error) {
    caught = error;
  } finally {
    database.close(false);
  }

  const thrown = Schema.decodeUnknownSync(
    Schema.Struct({ code: Schema.String, errno: Schema.Finite }),
  )(caught);

  expect(thrown).toEqual({ code: "SQLITE_CONSTRAINT_PRIMARYKEY", errno: 1555 });
  expect(isSqliteBusy(thrown)).toBe(false);
});
