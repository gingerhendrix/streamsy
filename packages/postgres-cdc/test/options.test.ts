import { expect, it } from "@effect/vitest";
import { Streamsy } from "@streamsy/core";
import { Array, Effect, Redacted, Schema } from "effect";
import { matchTables } from "../src/admin.ts";
import { resolve } from "../src/options.ts";
import { options, Row, TestDb } from "./support/fixtures.ts";

class WithFrontier extends Streamsy.state<WithFrontier>()("PostgresCdcTest/Frontier", "pg/f", {
  params: {},
  collections: { projects: { schema: Row, key: "id" }, frontier: Streamsy.frontier },
}) {}

class TwoFrontiers extends Streamsy.state<TwoFrontiers>()("PostgresCdcTest/Two", "pg/two", {
  params: {},
  collections: {
    projects: { schema: Row, key: "id" },
    first: Streamsy.frontier,
    second: { ...Streamsy.frontier },
  },
}) {}

class OnlyFrontier extends Streamsy.state<OnlyFrontier>()("PostgresCdcTest/Only", "pg/only", {
  params: {},
  collections: { frontier: Streamsy.frontier },
}) {}

const Labelled = Schema.Struct({ labelId: Schema.Int, name: Schema.String });

class Renamed extends Streamsy.state<Renamed>()("PostgresCdcTest/Renamed", "pg/renamed", {
  params: {},
  collections: { labels: { schema: Labelled, key: "labelId" } },
}) {}

const base = { url: Redacted.make("postgres://unused"), publication: "pub", slot: "slot" };

const published = (
  schema: string,
  name: string,
  overrides: Partial<Published> = {},
): Published => ({
  schema,
  name,
  oid: 10,
  keyTypeOid: 23,
  identity: "d",
  filtered: false,
  partial: false,
  allChanges: true,
  keys: ["id"],
  columns: ["id", "name"],
  columnTypes: [23, 25],
  ...overrides,
});

interface Published {
  readonly schema: string;
  readonly name: string;
  readonly oid: number;
  readonly keyTypeOid: number;
  readonly identity: string;
  readonly filtered: boolean;
  readonly partial: boolean;
  readonly allChanges: boolean;
  readonly keys: ReadonlyArray<string>;
  readonly columns: ReadonlyArray<string>;
  readonly columnTypes: ReadonlyArray<number>;
}

it("resolve applies each default in one place", () => {
  const resolved = resolve(options);
  expect(resolved).toMatchObject({
    publication: "changes",
    slot: "changes_slot",
    source: "changes_slot",
    pageSize: 1000,
    maxTransactionChanges: 100000,
    frontier: undefined,
    failover: false,
  });
  expect(
    Array.map(resolved.tables, (table) => [table.collection, table.schema, table.name]),
  ).toEqual([
    ["projects", "public", "projects"],
    ["labels", "public", "labels"],
  ]);
  expect(resolved.output).toBe(options.output);
});

const map = () => ({ id: 1 });

it("tables maps a collection to a named or schema-qualified table", () => {
  const resolved = resolve({
    ...options,
    source: "app",
    pageSize: 1,
    maxTransactionChanges: 5,
    failover: true,
    tables: { projects: { table: "work" }, labels: { table: "audit.labels", map } },
  });

  expect(resolved).toMatchObject({
    source: "app",
    pageSize: 1,
    maxTransactionChanges: 5,
    failover: true,
  });
  expect(resolved.tables).toMatchObject([
    { collection: "projects", schema: "public", name: "work", keyField: "id" },
    { collection: "labels", schema: "audit", name: "labels", keyField: "id", map },
  ]);
  expect(resolved.tables[0]).not.toHaveProperty("map");
});

it("the frontier collection is found by schema identity and maps to no table", () => {
  const resolved = resolve({ ...base, output: WithFrontier.at({}) });
  expect(resolved.frontier).toBe("frontier");
  expect(Array.map(resolved.tables, (table) => table.collection)).toEqual(["projects"]);
});

for (const [name, make] of [
  ["publication", () => resolve({ ...options, publication: "Bad-Name" })],
  ["slot", () => resolve({ ...options, slot: "1slot" })],
  ["source", () => resolve({ ...options, source: "" })],
  ["pageSize 0", () => resolve({ ...options, pageSize: 0 })],
  ["pageSize 100001", () => resolve({ ...options, pageSize: 100001 })],
  ["pageSize 1.5", () => resolve({ ...options, pageSize: 1.5 })],
  ["maxTransactionChanges 0", () => resolve({ ...options, maxTransactionChanges: 0 })],
  ["table a.b.c", () => resolve({ ...options, tables: { projects: { table: "a.b.c" } } })],
  ["table .name", () => resolve({ ...options, tables: { projects: { table: ".name" } } })],
  [
    "two collections on one table",
    () => resolve({ ...options, tables: { labels: { table: "projects" } } }),
  ],
  ["two frontier collections", () => resolve({ ...base, output: TwoFrontiers.at({}) })],
  ["no table collection", () => resolve({ ...base, output: OnlyFrontier.at({}) })],
  [
    "tables names the frontier collection",
    () => resolve({ ...base, output: WithFrontier.at({}), tables: { frontier: { table: "x" } } }),
  ],
] as const) {
  it(`a bad option is a RangeError: ${name}`, () => {
    expect(make).toThrow(RangeError);
  });
}

it("a tables entry for an undeclared collection is a RangeError", () => {
  const tables = { missing: { table: "x" } };
  // SAFETY: the type rejects this key. The test passes it as a caller without types would.
  expect(() => resolve({ ...options, tables } as Parameters<typeof resolve>[0])).toThrow(
    RangeError,
  );
});

it.effect("the publication must hold exactly the declared tables", () =>
  Effect.gen(function* () {
    const resolved = resolve(options);
    expect(
      yield* matchTables(resolved, [published("public", "projects")]).pipe(Effect.flip),
    ).toMatchObject({
      _tag: "PublicationMismatch",
      message: expect.stringContaining("public.labels"),
    });
    expect(
      yield* matchTables(resolved, [
        published("public", "labels"),
        published("public", "projects"),
        published("public", "extra"),
      ]).pipe(Effect.flip),
    ).toMatchObject({
      _tag: "PublicationMismatch",
      message: expect.stringContaining("public.extra"),
    });

    const tables = yield* matchTables(resolved, [
      published("public", "labels", { oid: 2 }),
      published("public", "projects", { oid: 1, identity: "f" }),
    ]);

    expect(tables).toMatchObject([
      { collection: "labels", key: "id", oid: 2 },
      { collection: "projects", key: "id", oid: 1 },
    ]);
  }),
);

for (const [name, overrides, tag] of [
  ["a row filter", { filtered: true }, "PublicationMismatch"],
  ["a column list", { partial: true }, "PublicationMismatch"],
  ["a missing operation", { allChanges: false }, "PublicationMismatch"],
  ["a composite key", { keys: ["id", "other"] }, "UnsupportedKey"],
  ["no primary key", { keys: [] }, "UnsupportedKey"],
  ["replica identity NOTHING", { identity: "n" }, "UnsupportedKey"],
  ["replica identity INDEX", { identity: "i" }, "UnsupportedKey"],
] as const) {
  it.effect(`a published table with ${name} fails ${tag}`, () =>
    Effect.gen(function* () {
      const resolved = resolve({ ...base, output: TestDb.at({}) });
      expect(
        yield* matchTables(resolved, [
          published("public", "labels"),
          published("public", "projects", overrides),
        ]).pipe(Effect.flip),
      ).toMatchObject({ _tag: tag });
    }),
  );
}

it.effect("without a map, the declared key must be the primary-key column", () =>
  Effect.gen(function* () {
    const resolved = resolve({ ...base, output: Renamed.at({}) });
    expect(
      yield* matchTables(resolved, [published("public", "labels", { keys: ["id"] })]).pipe(
        Effect.flip,
      ),
    ).toMatchObject({ _tag: "UnsupportedKey", table: "public.labels" });
    expect(
      yield* matchTables(resolved, [published("public", "labels", { keys: ["labelId"] })]),
    ).toMatchObject([{ key: "labelId", keyField: "labelId" }]);

    const mapped = resolve({
      ...base,
      output: Renamed.at({}),
      tables: { labels: { map: (row) => ({ labelId: row.id ?? null, name: row.name ?? null }) } },
    });

    expect(
      yield* matchTables(mapped, [published("public", "labels", { keys: ["id"] })]),
    ).toMatchObject([{ key: "id", keyField: "labelId" }]);
  }),
);
