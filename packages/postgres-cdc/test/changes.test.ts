import { expect, it } from "@effect/vitest";
import { Effect, Exit, Schema } from "effect";
import { mapChange, mapRow, rowKey } from "../src/changes.ts";
import { labels, projects, relation } from "./support/fixtures.ts";

it.effect("pg-types values become JSON and custom mapping/schema are validated", () =>
  Effect.gen(function* () {
    expect(
      yield* mapRow(projects, {
        id: 1,
        // oxlint-disable-next-line effecttsgo/global-date-in-effect -- A Date is the pg-types value under test.
        time: new Date("2026-01-01Z"),
        big: 23n,
        bytes: Buffer.from("abc"),
        nil: null,
        nested: { valid: [1, true] },
      }),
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

    expect(yield* mapRow(mapped, { id: 123 })).toEqual({ id: "custom" });
    expect(Exit.isFailure(yield* Effect.exit(mapRow(projects, { id: 1, poison: undefined })))).toBe(
      true,
    );
    const poison = yield* mapRow(projects, { poison: new Set() }).pipe(Effect.flip);
    expect(poison).toMatchObject({
      _tag: "DecodePoison",
      table: "public.projects",
      column: "poison",
    });
  }),
);

it.effect("DEFAULT deletes have only keys; FULL deletes retain mapped old values", () =>
  Effect.gen(function* () {
    const defaultDelete = yield* mapChange([projects], {
      tag: "delete",
      relation: relation(projects),
      key: { id: 1 },
      old: null,
    });

    expect(defaultDelete).toMatchObject([
      { operation: "delete", entry: { _tag: "Delete", key: 1 } },
    ]);
    expect(defaultDelete[0]?.entry).not.toHaveProperty("oldValue");

    const fullDelete = yield* mapChange([labels], {
      tag: "delete",
      relation: relation(labels, true),
      key: null,
      old: { id: 2, name: "blue" },
    });

    expect(fullDelete).toMatchObject([{ entry: { oldValue: { id: 2, name: "blue" } } }]);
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
