import { expect, it } from "@effect/vitest";
import { Effect, Schema } from "effect";
import { mapChange, mapRow, rowKey } from "../src/changes.ts";
import type { Table } from "../src/options.ts";
import { labels, projects, relation } from "./support/fixtures.ts";

const Json = Schema.Record(Schema.String, Schema.Json);

/** A table whose collection keeps every JSON column. */
const loose: Table = {
  ...projects,
  decode: Schema.decodeUnknownEffect(Json),
};

const withMap = (map: NonNullable<Table["map"]>, keyField = "id"): Table => ({
  ...projects,
  keyField,
  map,
  decode: Schema.decodeUnknownEffect(Json),
});

it.effect("driver values become JSON before the collection schema decodes them", () =>
  Effect.gen(function* () {
    expect(
      (yield* mapRow(
        loose,
        {
          id: 1,
          // oxlint-disable-next-line effecttsgo/global-date-in-effect -- A Date is the pg-types value under test.
          time: new Date("2026-01-01Z"),
          big: 23n,
          bytes: Buffer.from("abc"),
          nil: null,
          nested: { valid: [1, true] },
        },
        {},
      )).value,
    ).toEqual({
      id: 1,
      time: "2026-01-01T00:00:00.000Z",
      big: "23",
      bytes: "YWJj",
      nil: null,
      nested: { valid: [1, true] },
    });
  }),
);

it.effect("the collection schema decodes the row and drops undeclared columns", () =>
  Effect.gen(function* () {
    expect(yield* mapRow(projects, { id: 1, name: "a", other: 3 }, {})).toEqual({
      key: 1,
      value: { id: 1, name: "a" },
    });
    expect(yield* mapRow(projects, { id: 1, name: 3 }, {}).pipe(Effect.flip)).toMatchObject({
      _tag: "RowDecodeFailed",
      table: "public.projects",
    });
  }),
);

it.effect("a value that is not JSON fails RowDecodeFailed with its column", () =>
  Effect.gen(function* () {
    expect(
      yield* mapRow(projects, { id: 1, poison: new Set() }, {}).pipe(Effect.flip),
    ).toMatchObject({
      _tag: "RowDecodeFailed",
      table: "public.projects",
      column: "poison",
    });
    expect(
      yield* mapRow(projects, { id: 1, poison: undefined }, {}).pipe(Effect.flip),
    ).toMatchObject({
      _tag: "RowDecodeFailed",
      column: "poison",
    });
  }),
);

it.effect("map runs on the JSON row, and a throwing map fails RowDecodeFailed", () =>
  Effect.gen(function* () {
    const mapped = withMap((row) => ({ ...row, label: `#${JSON.stringify(row.id)}` }));
    expect((yield* mapRow(mapped, { id: 7, time: 9n }, {})).value).toEqual({
      id: 7,
      time: "9",
      label: "#7",
    });

    const throwing = withMap(() => {
      throw new Error("bad row");
    });

    expect(yield* mapRow(throwing, { id: 1 }, {}).pipe(Effect.flip)).toMatchObject({
      _tag: "RowDecodeFailed",
      table: "public.projects",
    });
  }),
);

it.effect("with a map, the key field must equal the primary key", () =>
  Effect.gen(function* () {
    const renamed = withMap(
      (row) => ({ projectId: row.id ?? null, name: row.name ?? null }),
      "projectId",
    );

    expect(yield* mapRow(renamed, { id: 4, name: "x" }, {})).toEqual({
      key: 4,
      value: { projectId: 4, name: "x" },
    });

    const moved = withMap((row) => ({ projectId: 99, name: row.name ?? null }), "projectId");
    expect(yield* mapRow(moved, { id: 4, name: "x" }, {}).pipe(Effect.flip)).toMatchObject({
      _tag: "UnsupportedKey",
      table: "public.projects",
    });
  }),
);

it.effect("DEFAULT deletes have only keys; FULL deletes keep the decoded old value", () =>
  Effect.gen(function* () {
    const defaultDelete = yield* mapChange([projects], {
      tag: "delete",
      relation: relation(projects),
      key: { id: 1 },
      old: null,
    });

    expect(defaultDelete).toMatchObject([{ _tag: "Delete", type: "projects", key: 1 }]);
    expect(defaultDelete[0]).not.toHaveProperty("oldValue");

    const fullDelete = yield* mapChange([labels], {
      tag: "delete",
      relation: relation(labels, true),
      key: null,
      old: { id: 2, name: "blue", other: true },
    });

    expect(fullDelete).toMatchObject([
      { _tag: "Delete", type: "labels", key: 2, oldValue: { id: 2, name: "blue" } },
    ]);
  }),
);

it.effect("an update that changes the primary key is a delete then an upsert", () =>
  Effect.gen(function* () {
    expect(
      yield* mapChange([projects], {
        tag: "update",
        relation: relation(projects),
        key: { id: 1 },
        old: null,
        new: { id: 2, name: "moved" },
      }),
    ).toMatchObject([
      { _tag: "Delete", type: "projects", key: 1 },
      { _tag: "Upsert", type: "projects", value: { id: 2, name: "moved" } },
    ]);
    expect(
      yield* mapChange([projects], {
        tag: "update",
        relation: relation(projects),
        key: null,
        old: null,
        new: { id: 2, name: "same key" },
      }),
    ).toMatchObject([{ _tag: "Upsert", value: { id: 2, name: "same key" } }]);
  }),
);

it.effect("unsupported keys and removed key columns fail typed", () =>
  Effect.gen(function* () {
    expect(yield* rowKey(projects, { id: null }).pipe(Effect.flip)).toMatchObject({
      _tag: "UnsupportedKey",
    });
    expect(
      yield* mapChange([projects], { ...relation(projects), columns: [] }).pipe(Effect.flip),
    ).toMatchObject({ _tag: "RelationChanged" });
  }),
);

it.effect("State keys reject empty, missing, null and non-finite values with UnsupportedKey", () =>
  Effect.gen(function* () {
    for (const id of ["", undefined, null, NaN, Infinity, -Infinity]) {
      expect(yield* rowKey(projects, { id }).pipe(Effect.flip)).toMatchObject({
        _tag: "UnsupportedKey",
      });
    }

    for (const id of [0, -1, "0", " "]) {
      expect(yield* rowKey(projects, { id })).toBe(id);
    }
  }),
);
