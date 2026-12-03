/* oxlint-disable effecttsgo/async-function -- Bun file/package import boundary. */
import { Effect } from "effect";
import { expect, test } from "vitest";
import { entryImports, matching } from "../../../examples/test-support/entry-imports.ts";

const dist = (name: string) => new URL(`../dist/${name}`, import.meta.url).pathname;

const drivers = [
  "@effect/sql-sqlite-",
  "@effect/sql-pg",
  "@effect/sql-mysql2",
  "@effect/platform-",
];

test("the root entry reaches no SQL driver or runtime platform", () => {
  expect(matching(entryImports(dist("index.js")), drivers)).toEqual([]);
});

test("each host entry reaches its own driver", () => {
  const bun = entryImports(dist("bun.js"));
  expect(bun.has("@effect/sql-sqlite-bun")).toBe(true);
  expect(matching(bun, ["@effect/platform-bun"])).not.toEqual([]);
  expect(entryImports(dist("durable-object.js")).has("@effect/sql-sqlite-do")).toBe(true);
});

test("the Deno SQLite helper leaves node:sqlite able to open a database", async () => {
  const { nodeSqliteCompat } = await import("../src/deno.ts");
  await Effect.runPromise(nodeSqliteCompat);
  await Effect.runPromise(nodeSqliteCompat);
  const { DatabaseSync } = await import("node:sqlite");
  const prototype: { enableLoadExtension?: unknown } = DatabaseSync.prototype;
  expect(prototype.enableLoadExtension).toBeTypeOf("function");
});

test("only the Deno entry reaches node:sqlite", () => {
  expect(entryImports(dist("index.js")).has("node:sqlite")).toBe(false);
});
