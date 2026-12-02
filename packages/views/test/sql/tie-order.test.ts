import { expect, it } from "@effect/vitest";
import { SqliteClient } from "@effect/sql-sqlite-bun";
import { Array as Arr, Effect } from "effect";
import { compareRowKeys, encodeRowKey } from "../../src/runtime/key.ts";
import { makeEngine } from "../../src/sql/engine.ts";
import { runtime } from "../../src/sql/runtime.ts";
import { fullRecompute } from "../support/full-recompute.ts";
import { plan, ref, source } from "./fixtures.ts";
import { migratedSqliteBackend } from "./support.ts";

const sqlite = SqliteClient.layer({ filename: ":memory:" });

const bmp = "\ue000\ue000";

const astral = "😀";

const astralRow = { id: astral, rankId: 1 };

const bmpRow = { id: bmp, rankId: 1 };

const items = [
  { key: astral, row: astralRow },
  { key: bmp, row: bmpRow },
];

const input = Arr.map(items, ({ key, row }) => ({
  sourceId: "items",
  kind: "upsert" as const,
  key,
  value: row,
}));

const top = (limit: number, expression = ref("row", "rankId")) =>
  plan("top", [
    source("items"),
    {
      kind: "top-n",
      id: "top",
      input: "items",
      limit,
      // Rows tie on the first term, so the final key term orders them.
      orderBy: [
        { expression, direction: "ascending" },
        { expression: ref("key"), direction: "ascending" },
      ],
    },
  ]);

it.live("orders astral and BMP top rows that tie on rank by the key term", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;
    const engine = yield* makeEngine({ top: top(2) });
    const changes = yield* engine.process(backend, "rows", input);
    expect(Arr.map(changes, ({ key }) => key)).toEqual([astral, bmp]);
  }).pipe(Effect.provide(sqlite)),
);

it.live("suppresses a top delta when the next unit removes the losing BMP tie", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;
    const engine = yield* makeEngine({ top: top(1) });
    expect(Arr.map(yield* engine.process(backend, "rows", input), ({ key }) => key)).toEqual([
      astral,
    ]);
    expect(
      yield* engine.process(backend, "rows", [{ sourceId: "items", kind: "delete", key: bmp }]),
    ).toEqual([]);
  }).pipe(Effect.provide(sqlite)),
);

it.live("replaces the top winner when the next unit removes the winning astral tie", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;
    const engine = yield* makeEngine({ top: top(1) });
    expect(Arr.map(yield* engine.process(backend, "rows", input), ({ key }) => key)).toEqual([
      astral,
    ]);
    expect(
      yield* engine.process(backend, "rows", [{ sourceId: "items", kind: "delete", key: astral }]),
    ).toEqual([
      { view: "top", kind: "delete", key: astral },
      { view: "top", kind: "upsert", key: bmp, value: { id: bmp, rankId: 1 } },
    ]);
  }).pipe(Effect.provide(sqlite)),
);

it.live("restores the reverse row-key order in a next-unit before image", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;
    const engine = yield* makeEngine({ top: top(2) });
    const [arrangement] = engine.program.arrangements.values();

    if (arrangement === undefined) throw new Error("Missing top arrangement");

    yield* engine.process(backend, "rows", input);
    const store = backend.store("rows");
    const rt = runtime(engine.program, store, {});

    yield* rt.apply(
      arrangement.relation,
      new Map([
        [
          encodeRowKey(bmp),
          {
            key: bmp,
            before: bmpRow,
            after: undefined,
          },
        ],
      ]),
    );
    const previous = yield* rt.lookup(arrangement, "[]", true, { limit: 1, reverse: true });
    expect(Arr.map(previous, ({ key }) => key)).toEqual([bmp]);
  }).pipe(Effect.provide(sqlite)),
);

it.live("orders rank ties by the key term in the engine and the oracle", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;
    const keyed = top(2, ref("key"));
    const engine = yield* makeEngine({ top: keyed });
    expect(Arr.map(yield* engine.process(backend, "rows", input), ({ key }) => key)).toEqual([
      astral,
      bmp,
    ]);
    expect(fullRecompute({ plan: keyed, sources: { items } }).ordered).toEqual([
      { partition: [], keys: [astral, bmp] },
    ]);
    expect(fullRecompute({ plan: top(2), sources: { items } }).ordered).toEqual([
      { partition: [], keys: [astral, bmp] },
    ]);
  }).pipe(Effect.provide(sqlite)),
);

it.live("sums floating-point operands in encoded row-key order", () =>
  Effect.gen(function* () {
    const backend = yield* migratedSqliteBackend;

    const grouped = plan("sum", [
      source("items"),
      {
        kind: "grouped-aggregate",
        id: "sum",
        input: "items",
        groupBy: { group: { kind: "literal", value: "all" } },
        aggregates: {
          total: { kind: "aggregate", function: "sum", expression: ref("row", "value") },
        },
      },
    ]);

    const engine = yield* makeEngine({ sum: grouped });

    const rows = [
      { key: "aa", row: { id: "aa", value: 1e16 } },
      { key: bmp, row: { id: bmp, value: -1e16 } },
      { key: astral, row: { id: astral, value: 1 } },
    ];

    const changes = yield* engine.process(
      backend,
      "rows",
      Arr.map(rows, ({ key, row }) => ({
        sourceId: "items",
        kind: "upsert" as const,
        key,
        value: row,
      })),
    );

    expect(changes).toEqual([
      { view: "sum", kind: "upsert", key: ["all"], value: { group: "all", total: 1 } },
    ]);
    expect(fullRecompute({ plan: grouped, sources: { items: rows } }).rows).toEqual([
      { key: ["all"], row: { group: "all", total: 1 } },
    ]);
  }).pipe(Effect.provide(sqlite)),
);

it("orders lone surrogates as replacement characters and breaks ties by code unit", () => {
  expect(compareRowKeys("s1:\ud800", "s1:\udfff")).toBeLessThan(0);
  expect(compareRowKeys("s1:\udfff", "s1:\ufffd")).toBeLessThan(0);
  expect(compareRowKeys("s1:\ufffd", "s1:\udfff")).toBeGreaterThan(0);
  expect(compareRowKeys("s1:\udfff", "s1:\udfff")).toBe(0);
  expect(compareRowKeys("s1:\ue000", "s1:\ud800")).toBeLessThan(0);
  expect(compareRowKeys("s2:\ud800a", "s2:\ufffdb")).toBeLessThan(0);
  expect(compareRowKeys("s2:\ud800a", "s2:😀")).toBeLessThan(0);
});
