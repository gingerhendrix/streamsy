import { expect, test } from "bun:test";
import { Effect, Exit, Schema } from "effect";
import { mapChange, mapRow, rowKey } from "../src/changes.ts";
import { labels, projects, relation } from "./fixtures.ts";

test("pg-types values become JSON and custom mapping/schema are validated", async () => {
  expect(
    await Effect.runPromise(
      mapRow(projects, {
        id: 1,
        time: new Date("2026-01-01Z"),
        big: 23n,
        bytes: Buffer.from("abc"),
        nil: null,
        nested: { valid: [1, true] },
      }),
    ),
  ).toEqual({
    id: 1,
    time: "2026-01-01T00:00:00.000Z",
    big: "23",
    bytes: "YWJj",
    nil: null,
    nested: { valid: [1, true] },
  });

  const mapped = {
    ...projects,
    map: () => ({ id: "custom" }),
    valueSchema: Schema.Struct({ id: Schema.String }),
  };

  expect(await Effect.runPromise(mapRow(mapped, { id: 123 }))).toEqual({ id: "custom" });
  expect(
    Exit.isFailure(await Effect.runPromiseExit(mapRow(projects, { id: 1, poison: undefined }))),
  ).toBe(true);
  const poison = await Effect.runPromise(mapRow(projects, { poison: new Set() }).pipe(Effect.flip));
  expect(poison).toMatchObject({
    _tag: "DecodePoison",
    table: "public.projects",
    column: "poison",
  });
});

test("DEFAULT deletes have only keys; FULL deletes retain mapped old values", async () => {
  const defaultDelete = await Effect.runPromise(
    mapChange([projects], {
      tag: "delete",
      relation: relation(projects),
      key: { id: 1 },
      old: null,
    }),
  );

  expect(defaultDelete).toMatchObject([{ operation: "delete", entry: { _tag: "Delete", key: 1 } }]);
  expect(defaultDelete[0]?.entry).not.toHaveProperty("oldValue");

  const fullDelete = await Effect.runPromise(
    mapChange([labels], {
      tag: "delete",
      relation: relation(labels, true),
      key: null,
      old: { id: 2, name: "blue" },
    }),
  );

  expect(fullDelete).toMatchObject([{ entry: { oldValue: { id: 2, name: "blue" } } }]);
});

test("unsupported keys and removed key columns fail typed", async () => {
  expect(await Effect.runPromise(rowKey(projects, { id: null }).pipe(Effect.flip))).toMatchObject({
    _tag: "UnsupportedKey",
  });
  expect(
    await Effect.runPromise(
      mapChange([projects], { ...relation(projects), columns: [] }).pipe(Effect.flip),
    ),
  ).toMatchObject({ _tag: "RelationChanged" });
});

test("State keys reject empty, missing, null and non-finite values with UnsupportedKey", async () => {
  for (const id of ["", undefined, null, NaN, Infinity, -Infinity]) {
    expect(await Effect.runPromise(rowKey(projects, { id }).pipe(Effect.flip))).toMatchObject({
      _tag: "UnsupportedKey",
    });
  }

  for (const id of [0, -1, "0", " "]) {
    expect(await Effect.runPromise(rowKey(projects, { id }))).toBe(id);
  }
});
