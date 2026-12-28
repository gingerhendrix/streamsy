/* oxlint-disable anti-slop-effect/no-service-constructor-imports -- The suite constructs its isolated engine or test scheduler. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test is an entry point with its own in-memory host. */
import { expect, it } from "@effect/vitest";
import {
  Array,
  Cause,
  Context,
  Effect,
  Exit,
  Layer,
  Option,
  Record,
  Schedule,
  Schema,
} from "effect";
import { TestClock } from "effect/testing";
import { SqlClient } from "effect/sql";
import {
  circuitHost,
  memoryDump,
  migrateReader,
  migrateViews,
  type Fixture,
} from "../support/memory.ts";
import { DurableState, Streamsy } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Projection, ProjectionWakeup, StateTable } from "@streamsy/projection";
import { AlarmSlot } from "../../../cloudflare/src/alarm.ts";
import { makeWakeups } from "../../../cloudflare/src/object-runtime.ts";
import { eventually } from "../../../projection/test/support/eventually.ts";
import { ViewPlanChanged, PlanCheckFailed, View, type TypedExpression } from "../../src/index.ts";
import { parameterReference } from "../../src/expression.ts";

const Item = Schema.Struct({ id: Schema.String, value: Schema.Struct({ score: Schema.Finite }) });

const Details = Schema.Struct({
  id: Schema.String,
  value: Schema.Struct({ label: Schema.optionalKey(Schema.String), active: Schema.Boolean }),
});

const Result = Schema.Struct({
  id: Schema.String,
  label: Schema.String,
  original: Schema.optionalKey(Schema.String),
  absent: Schema.optionalKey(Schema.String),
});

/** The throw from a synchronous `View.circuit` declaration. */
class CircuitDeclarationThrew extends Schema.TaggedError<
  CircuitDeclarationThrew,
  { readonly brand: unique symbol }
>()("CircuitDeclarationThrew", { cause: Schema.Unknown }) {}

class Source extends Streamsy.state<Source>()("ViewsTest/ApiSource", "view-api/source/:minimum", {
  params: { minimum: Schema.FiniteFromString },
  collections: { item: { schema: Item, key: "id" }, details: { schema: Details, key: "id" } },
}) {}

class Results extends Streamsy.state<Results>()(
  "ViewsTest/ApiResults",
  "view-api/results/:minimum/g/:generation",
  {
    params: { ...Source.paramCodecs, generation: Schema.FiniteFromString },
    collections: { row: { schema: Result, key: "id" } },
  },
) {}

class Mirror extends Streamsy.state<Mirror>()(
  "ViewsTest/ApiMirror",
  "view-api/mirror/:minimum/g/:generation",
  {
    params: Results.paramCodecs,
    collections: { row: { schema: Item, key: "id" } },
  },
) {}

class RoutedMirror extends Streamsy.state<RoutedMirror>()(
  "ViewsTest/ApiRoutedMirror",
  "view-api/routed/:minimum/g/:generation/:bucket",
  {
    params: { ...Results.paramCodecs, bucket: Schema.String },
    collections: { row: { schema: Item, key: "id" } },
  },
) {}

const Table = StateTable.define(Results);

const MirrorTable = StateTable.define(Mirror);

const items = View.from(Source, "item");

const details = View.from(Source, "details");

const joined = items.leftJoin(details, {
  as: "details",
  on: (item, right) => item.id.eq(right.id),
});

const bindings = [{ minimum: 1 }, { minimum: 3 }];

const append = (
  entries: Array.NonEmptyReadonlyArray<DurableState.Entry<typeof Source.collections>>,
) =>
  Source.use((source) =>
    Effect.forEach(
      bindings,
      (params) => source.at(params).append(DurableState.changes(Source, entries)),
      { discard: true },
    ),
  );

const seed = Effect.gen(function* () {
  yield* migrateViews;
  yield* migrateReader;
  const source = yield* Source;

  for (const params of bindings) yield* source.at(params).create();
  yield* append([
    DurableState.upsert("item", { id: "missing-alias", value: { score: 1 } }),
    DurableState.upsert("item", { id: "missing-leaf", value: { score: 2 } }),
    DurableState.upsert("item", { id: "present", value: { score: 3 } }),
    DurableState.upsert("item", { id: "hidden", value: { score: 4 } }),
    DurableState.upsert("details", { id: "missing-leaf", value: { active: true } }),
    DurableState.upsert("details", { id: "present", value: { label: "original", active: true } }),
    DurableState.upsert("details", { id: "hidden", value: { label: "hidden", active: false } }),
  ]);
});

const filter = View.fn(
  "active-by-minimum",
  1,
  (score: number, minimum: number, active: boolean | undefined) =>
    score >= minimum && active !== false,
);

const throwingLabel = View.fn("api/throwing-label", 1, (_id: string): string => {
  throw new Error("no label");
});

const absentLabel = joined.select((row) => ({
  id: row.id,
  label: row.details.unwrap().value.label.orElse("missing"),
}));

const buildResult = (name: string, version: number) => {
  const label = View.fn(
    name,
    version,
    (detail: typeof Details.Type | undefined, value: string | undefined) =>
      value ?? (detail === undefined ? "no alias" : "no label"),
  );

  const absent = View.fn("omit", 1, (_value: string | undefined): string | undefined => undefined);

  return (minimum: TypedExpression<number>) =>
    joined
      .where((row) => filter(row.value.score, minimum, row.details.value.active))
      .select((row) => ({
        id: row.id,
        label: label(row.details, row.details.value.label),
        original: row.details.value.label,
        absent: absent(row.details.value.label),
      }));
};

const definition = {
  id: "api-circuit",
  params: Source.paramCodecs,
  output: Projection.perGeneration(Results, "generation"),
};

const circuit = (name = "label", version = 1) =>
  View.circuit({
    ...definition,
    views: ({ minimum }) => ({ row: buildResult(name, version)(minimum) }),
  });

const namedParameterCircuit = (name: "minimum" | "other") =>
  View.circuit({
    ...definition,
    params: { ...Source.paramCodecs, other: Schema.FiniteFromString },
    views: (params) => ({ row: buildResult("label", 1)(params[name]) }),
  });

const planHashes = Effect.gen(function* () {
  const sql = yield* Effect.serviceOption(SqlClient.SqlClient);

  if (Option.isNone(sql))
    return Array.map((yield* memoryDump).circuits, ({ plan_hash }) => plan_hash);

  const client = sql.value;

  return Array.map(
    yield* client<{ plan_hash: string }>`SELECT plan_hash FROM streamsy_view_circuits`,
    ({ plan_hash }) => plan_hash,
  );
});

const resultRows = (params: { readonly minimum: number; readonly generation: number }) =>
  Effect.gen(function* () {
    const table = Table.at(params);
    yield* Projection.run(table);
    const rows = yield* table.list("row");

    return new Map(Array.map(rows.rows, ({ key, value }) => [key, value]));
  });

export function registerApi(fixture: Fixture) {
  const host = Projection.Registry.layer.pipe(
    Layer.provideMerge(circuitHost(fixture, Streamsy.group(Source, Results, Mirror, RoutedMirror))),
  );

  it.effect("resolves missing function arguments and binds decoded parameters per namespace", () =>
    Effect.gen(function* () {
      yield* seed;
      const declaration = circuit();

      for (const minimum of [1, 3]) {
        yield* Projection.run(declaration.at({ minimum }));
      }

      expect([...(yield* resultRows({ minimum: 1, generation: 1 })).values()]).toEqual([
        { id: "missing-alias", label: "no alias" },
        { id: "missing-leaf", label: "no label" },
        { id: "present", label: "original", original: "original" },
      ]);
      expect([...(yield* resultRows({ minimum: 3, generation: 1 })).values()]).toEqual([
        { id: "present", label: "original", original: "original" },
      ]);
      expect(new Set(yield* planHashes).size).toBe(1);

      yield* append([DurableState.remove("details", "present")]);
      yield* Projection.run(declaration.at({ minimum: 1 }));
      expect((yield* resultRows({ minimum: 1, generation: 1 })).get("present")).toEqual({
        id: "present",
        label: "no alias",
      });

      for (const changed of [circuit("new-name"), circuit("label", 2)]) {
        const fault = yield* Projection.run(changed.at({ minimum: 3 })).pipe(Effect.flip);
        expect(fault).toBeInstanceOf(ViewPlanChanged);
        expect(fault).toMatchObject({
          _tag: "ViewPlanChanged",
          id: "api-circuit",
          generation: 1,
          params: { minimum: "3" },
          stored: expect.any(String),
          requested: expect.any(String),
        });

        if (Schema.is(ViewPlanChanged)(fault)) {
          expect(fault.stored).not.toBe(fault.requested);
          expect(fault.message).toBe(
            `View circuit api-circuit generation 1 has a stored plan ${fault.stored}, and this deploy declares ${fault.requested}. Raise generation to rebuild.`,
          );
        }
      }
    }).pipe(Effect.provide(host)),
  );

  it.effect("stores the same plan hash for equivalent output and outputs declarations", () =>
    Effect.gen(function* () {
      yield* seed;

      const multiple = View.circuitOutputs({
        id: definition.id,
        params: definition.params,
        outputs: { output: Projection.perGeneration(Results, "generation") },
        views: ({ minimum }) => ({ output: { row: buildResult("label", 1)(minimum) } }),
      });

      yield* Projection.run(circuit().at({ minimum: 1 }));
      yield* Projection.run(multiple.at({ minimum: 3 }));

      const stored = yield* planHashes;

      expect(stored).toHaveLength(2);
      expect(stored[0]).toMatch(/^[0-9a-f]{8}$/);
      expect(stored[0]).toBe(stored[1]);
    }).pipe(Effect.provide(host)),
  );

  it.effect("projects a row from a whole left-joined alias and a binding parameter", () =>
    Effect.gen(function* () {
      yield* seed;

      const project = View.fn(
        "project-item",
        1,
        (id: string, detail: typeof Details.Type | undefined, minimum: number) => ({
          id,
          label: `${minimum}: ${detail === undefined ? "no alias" : (detail.value.label ?? "no label")}`,
        }),
      );

      const declaration = View.circuit({
        ...definition,
        views: ({ minimum }) => ({
          row: joined.selectRow((row) => project(row.id, row.details, minimum)),
        }),
      });

      const minimum = 3;
      yield* Projection.run(declaration.at({ minimum }));
      const rows = yield* resultRows({ minimum, generation: 1 });

      expect(rows.get("missing-alias")).toEqual({
        id: "missing-alias",
        label: "3: no alias",
      });
      expect(rows.get("present")).toEqual({
        id: "present",
        label: "3: original",
      });
    }).pipe(Effect.provide(host)),
  );

  it.effect("parameter reference names change the plan hash", () =>
    Effect.gen(function* () {
      yield* seed;

      const params = { minimum: 1, other: 1 };
      yield* Projection.run(namedParameterCircuit("minimum").at(params));
      yield* append([DurableState.remove("details", "present")]);
      expect(
        yield* Projection.run(namedParameterCircuit("other").at(params)).pipe(Effect.flip),
      ).toBeInstanceOf(ViewPlanChanged);
    }).pipe(Effect.provide(host)),
  );

  it.effect(
    "owns multiple outputs with independent collection names and commits a wake deadline",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(0);
        yield* seed;

        const declaration = View.circuitOutputs({
          id: "api-multi",
          params: Source.paramCodecs,
          outputs: {
            selected: Projection.perGeneration(Results, "generation"),
            original: Projection.perGeneration(Mirror, "generation"),
          },
          views: ({ minimum }) => ({
            selected: { row: buildResult("label", 1)(minimum) },
            original: { row: items },
          }),
          wakeAt: (unit) => (Option.isNone(unit.due) ? Projection.wakeAt(100) : undefined),
        });

        const params = { minimum: 1 };
        expect((yield* Projection.run(declaration.at(params))).wakeAt).toEqual(Option.some(100));
        const outputParams = { ...params, generation: 1 };
        expect((yield* resultRows(outputParams)).size).toBe(3);
        const mirror = yield* Mirror;
        const table = MirrorTable.at(outputParams);
        yield* Projection.run(table);
        expect((yield* table.list("row")).rows.length).toBe(4);
        yield* TestClock.adjust(100);
        const wake = yield* Projection.run(declaration.at(params));
        expect(wake).toMatchObject({ units: 1, items: 0, wakeAt: Option.none() });
        expect((yield* Projection.run(declaration.at(params))).units).toBe(0);

        const tail = (yield* mirror.at({ ...params, generation: 1 }).head()).offset;
        const checkpoint = yield* Projection.saved(declaration.at(params));
        yield* (yield* Results).at({ ...params, generation: 1 }).append([], { close: true });
        yield* append([DurableState.upsert("item", { id: "new", value: { score: 5 } })]);
        yield* Projection.run(declaration.at(params)).pipe(Effect.flip);
        expect((yield* mirror.at({ ...params, generation: 1 }).head()).offset).toBe(tail);
        expect(yield* Projection.saved(declaration.at(params))).toEqual(checkpoint);
      }).pipe(Effect.provide(host)),
  );

  it.effect("View.saved reads each output of a circuitOutputs binding and skips routed ones", () =>
    Effect.gen(function* () {
      yield* seed;

      const binding = View.circuitOutputs({
        id: "api-saved-outputs",
        params: Source.paramCodecs,
        outputs: {
          selected: Projection.perGeneration(Results, "generation"),
          original: Projection.perGeneration(Mirror, "generation"),
          routed: Projection.perGeneration(RoutedMirror, "generation", { routeBy: ["bucket"] }),
        },
        views: ({ minimum }) => ({
          selected: { row: buildResult("label", 1)(minimum) },
          original: { row: items },
          routed: { row: View.routed(items, { by: (row) => ({ bucket: row.id }) }) },
        }),
      }).at(bindings[0]!);

      expect(yield* View.saved(binding)).toEqual({
        rows: { selected: { row: [] }, original: { row: [] } },
      });

      yield* Projection.run(binding);
      const { rows } = yield* View.saved(binding);

      expect(new Set(Record.keys(rows))).toEqual(new Set(["original", "selected"]));
      // Encoded row-key order, as View.live orders rows: a string key encodes as
      // `s<length>:<key>`, so "s12:missing-leaf" sorts before "s7:present".
      expect(rows.selected.row).toEqual([
        { id: "missing-leaf", label: "no label" },
        { id: "missing-alias", label: "no alias" },
        { id: "present", label: "original", original: "original" },
      ]);
      expect(Array.map(rows.original.row, (row) => row.id)).toEqual([
        "missing-leaf",
        "missing-alias",
        "hidden",
        "present",
      ]);
      expect(rows.original.row[0]).toEqual({ id: "missing-leaf", value: { score: 2 } });

      const routed = yield* RoutedMirror;
      expect(
        (yield* routed.at({ ...bindings[0]!, generation: 1, bucket: "present" }).collect()).items,
      ).toHaveLength(1);
    }).pipe(Effect.provide(host)),
  );

  it.effect("View.saved rejects a View.circuit with a routed output as a defect", () =>
    Effect.gen(function* () {
      const binding = View.circuit({
        id: "api-saved-routed",
        params: Source.paramCodecs,
        output: Projection.perGeneration(RoutedMirror, "generation", { routeBy: ["bucket"] }),
        views: { row: View.routed(items, { by: (row) => ({ bucket: row.id }) }) },
      }).at(bindings[0]!);

      // @ts-expect-error View.saved does not read a routed output
      const exit = yield* View.saved(binding).pipe(Effect.exit);
      const defect = Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;
      expect(defect).toBeInstanceOf(PlanCheckFailed);
      expect(defect).toMatchObject({
        issues: [{ code: "routed-output-read", output: "output", path: "output" }],
      });
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
    }).pipe(Effect.provide(host)),
  );

  it.live(
    "creates empty outputs on the first unit and fails if a later append finds one missing",
    () =>
      Effect.gen(function* () {
        yield* seed;
        const params = bindings[0]!;
        const outputParams = { ...params, generation: 1 };

        const binding = View.circuitOutputs({
          id: "api-empty-output",
          params: Source.paramCodecs,
          outputs: {
            selected: Projection.perGeneration(Results, "generation"),
            original: Projection.perGeneration(Mirror, "generation"),
          },
          views: ({ minimum }) => ({
            selected: { row: buildResult("empty", 1)(minimum).where((row) => row.id.eq("new")) },
            original: { row: items },
          }),
        }).at(params);

        yield* Projection.run(binding);
        const selected = yield* Results;
        const original = yield* Mirror;
        expect((yield* selected.at(outputParams).head()).offset).toBe(ZERO_OFFSET);
        const checkpoint = yield* Projection.saved(binding);
        yield* original.at(outputParams).remove();
        yield* append([DurableState.upsert("item", { id: "new", value: { score: 5 } })]);

        expect(yield* Projection.run(binding).pipe(Effect.flip)).toMatchObject({
          phase: "handler",
          reason: { _tag: "OutputRejected" },
        });
        expect(yield* Projection.saved(binding)).toEqual(checkpoint);
        expect((yield* selected.at(outputParams).head()).offset).toBe(ZERO_OFFSET);
        expect(yield* original.at(outputParams).head().pipe(Effect.flip)).toMatchObject({
          _tag: "StreamNotFound",
        });
      }).pipe(Effect.provide(host)),
  );

  it("rejects a legacy circuit version at declaration", () => {
    const result = buildResult("label", 1);

    const declare = (version: number | undefined) => {
      const legacy = { ...definition, version };

      return View.circuit({
        ...legacy,
        views: ({ minimum }) => ({ row: result(minimum) }),
      });
    };

    expect(() => declare(3)).toThrow(
      new RangeError(
        "Projection api-circuit: version was removed. Raise generation above every generation the projection has used.",
      ),
    );
    expect(declare(undefined).generation).toBe(1);
  });

  it("rejects legacy versions in multi-output circuit declarations", () => {
    const result = buildResult("label", 1);

    const declare = (version: number | undefined) => {
      const legacy = { version };

      return View.circuitOutputs({
        ...legacy,
        id: definition.id,
        params: definition.params,
        outputs: {
          result: definition.output,
          mirror: Projection.perGeneration(Mirror, "generation"),
        },
        views: ({ minimum }) => ({ result: { row: result(minimum) }, mirror: { row: items } }),
      });
    };

    expect(() => declare(1)).toThrow(
      new RangeError(
        "Projection api-circuit: version was removed. Remove version: 1 from the declaration.",
      ),
    );
    expect(() => declare(3)).toThrow(
      new RangeError(
        "Projection api-circuit: version was removed. Raise generation above every generation the projection has used.",
      ),
    );
    expect(declare(undefined).generation).toBe(1);
  });

  it("rejects invalid joins, aggregates, top bounds and parameter references from View.from", () => {
    const invalid = items
      .join(details, { as: "", on: (item, right) => item.id.ne(right.id) })
      .where((row) => row.value.score.gt(parameterReference<number>("other")))
      .top({ by: () => [], limit: 0 })
      .groupBy(() => ({}))
      .aggregate(() => ({}))
      .select(() => ({ id: View.literal("id"), value: View.literal({ score: 1 }) }));

    const { cause } = Effect.runSync(
      Effect.flip(
        Effect.try({
          try: () =>
            View.circuit({
              id: "api-invalid",
              params: Source.paramCodecs,
              output: Projection.perGeneration(Mirror, "generation"),
              views: () => ({ row: invalid }),
            }),
          catch: (thrown) => new CircuitDeclarationThrew({ cause: thrown }),
        }),
      ),
    );

    expect(cause).toBeInstanceOf(PlanCheckFailed);

    if (!Schema.is(PlanCheckFailed)(cause)) throw new Error("Expected circuit plan issues");
    expect(Array.map(cause.issues, (issue) => issue.code)).toEqual(
      expect.arrayContaining([
        "join-alias-conflict",
        "non-equality-join",
        "undeclared-parameter",
        "invalid-top-limit",
        "unstable-top-order",
        "aggregate-shape-mismatch",
      ]),
    );
  });

  it("rejects unwrapped State classes in both output forms", () => {
    const single = { ...definition, output: Mirror, views: { row: items } };

    const multiple = {
      id: "unwrapped-multi",
      params: definition.params,
      outputs: { original: Mirror },
      views: { original: { row: items } },
    };

    // @ts-expect-error an unwrapped output is invalid
    expect(() => View.circuit(single)).toThrow(PlanCheckFailed);
    // @ts-expect-error each output must be wrapped
    expect(() => View.circuitOutputs(multiple)).toThrow(
      "outputs.original: Circuit output original requires Projection.perGeneration (unwrapped-output)",
    );
  });

  it("rejects partial and duplicate output coverage at declaration time", () => {
    expect(() =>
      View.circuit({
        ...definition,
        output: Projection.perGeneration(Results, "generation"),
        // @ts-expect-error views needs a view for each output collection
        views: {},
      }),
    ).toThrow("Missing view for output collection");
    expect(() =>
      View.circuitOutputs({
        id: "partial",
        params: Source.paramCodecs,
        outputs: {
          a: Projection.perGeneration(Mirror, "generation"),
          b: Projection.perGeneration(Results, "generation"),
        },
        // @ts-expect-error views needs a view for each output collection
        views: { a: { row: items }, b: {} },
      }),
    ).toThrow("Missing view for output collection");
    expect(() =>
      View.circuitOutputs({
        id: "duplicate",
        params: Source.paramCodecs,
        outputs: {
          a: Projection.perGeneration(Mirror, "generation"),
          b: Projection.perGeneration(Mirror, "generation"),
        },
        views: { a: { row: items }, b: { row: items } },
      }),
    ).toThrow("Duplicate output State class");
  });

  for (const alarm of [false, true]) {
    for (const fault of ["plan", "data", "fan-out", "function"] as const) {
      it.effect(`permanent circuit faults stop (alarm=${alarm}, fault=${fault})`, () =>
        Effect.gen(function* () {
          yield* TestClock.setTime(0);
          yield* seed;
          let steps = 0;
          const minimum = 1;

          const retry = {
            schedule: Schedule.spaced("1 millis").pipe(
              Schedule.modifyDelay(({ duration }) =>
                Effect.sync(() => {
                  steps += 1;

                  return duration;
                }),
              ),
            ),
          };

          const bad = View.circuit({
            ...definition,
            bindingRetry: retry,
            maxAffectedKeys: fault === "fan-out" ? 1 : undefined,
            views: (params) => ({
              row: {
                plan: () => buildResult("changed", 1)(params.minimum),
                function: () =>
                  items.select((row) => ({ id: row.id, label: throwingLabel(row.id) })),
                data: () => absentLabel,
                "fan-out": () => absentLabel,
              }[fault](),
            }),
          });

          const binding = bad.at({ minimum });

          if (fault === "plan") {
            yield* Projection.run(circuit().at({ minimum }));
            yield* append([DurableState.remove("details", "present")]);
          }

          const before = yield* Projection.saved(binding);
          const registry = yield* Projection.Registry;
          const context = yield* Effect.context<Layer.Success<typeof host>>();

          const scheduler = alarm
            ? yield* makeWakeups<Layer.Success<typeof host>>(
                Context.add(context, AlarmSlot, {
                  current: Effect.succeedNone,
                  arm: () => Effect.void,
                  clear: Effect.void,
                }),
                [ProjectionWakeup.attach(bad, { durable: true })],
              )
            : undefined;

          if (!alarm) yield* Layer.build(Projection.attach(bad, { durable: true }));
          yield* registry.schedule(binding);

          if (scheduler) yield* scheduler.alarm;

          const failed = yield* eventually(
            registry.failed(binding),
            (entries) => entries[0]?.stopped === true,
          );

          expect(failed[0]).toMatchObject({
            attempts: 1,
            stopped: true,
            exhausted: false,
            dueAt: Option.none(),
            failure: Option.some({
              reason: Option.some("NonRetryableHandler"),
              message: expect.stringContaining(
                {
                  plan: "has a stored plan",
                  data: "cannot unwrap an absent value",
                  "fan-out": "maxAffectedKeys (1) exceeded at key",
                  function: "View.fn api/throwing-label version 1 threw: no label",
                }[fault],
              ),
            }),
          });
          yield* append([DurableState.upsert("item", { id: "later", value: { score: 5 } })]);
          yield* TestClock.adjust(60_000);

          if (scheduler) yield* scheduler.alarm;
          expect(steps).toBe(0);
          expect((yield* registry.failed(binding))[0]?.attempts).toBe(1);
          expect(yield* Projection.saved(binding)).toEqual(before);

          if (fault === "function") {
            const failure = yield* Projection.run(binding).pipe(Effect.flip);

            expect(failure).toMatchObject({
              _tag: "ViewDataFault",
              output: "output",
              view: "row",
              key: expect.any(String),
              reason: {
                _tag: "FunctionFailed",
                fn: "api/throwing-label",
                version: 1,
                cause: new Error("no label"),
              },
            });
          }

          if (fault === "fan-out") {
            const output = yield* Results;

            expect(
              yield* output.at({ minimum, generation: 1 }).head().pipe(Effect.flip),
            ).toMatchObject({
              _tag: "StreamNotFound",
            });
          }
        }).pipe(Effect.provide(host)),
      );
    }
  }
}
