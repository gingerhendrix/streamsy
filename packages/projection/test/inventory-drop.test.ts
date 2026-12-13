/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provisions its own isolated SQLite host. */
import { expect } from "vitest";
import { it } from "@effect/vitest";
import { Array, Clock, Effect, Option } from "effect";
import { Projection } from "@streamsy/projection";
import { canonicalParams, encodeKey } from "../src/unit.ts";
import { Numbers, numbers } from "./support/generation-outputs.ts";
import { currentMarks, currentRecords } from "./support/owner-parts.ts";
import { ID, host, ids, missing, owned, routeList, seed } from "./support/owned-streams.ts";

it.effect("forget keeps the records, so inventory lists the binding as absent", () =>
  Effect.gen(function* () {
    const params = { workspace: "forgotten" };
    const binding = numbers(true, 1).at(params);

    yield* seed(params.workspace);
    yield* Projection.run(binding);
    yield* Projection.forget(binding);

    expect(yield* routeList(binding)).toEqual(owned(params.workspace));
    expect(yield* Projection.inventory({ id: ID })).toEqual([
      { generation: 1, params, record: "absent", streams: 2 },
    ]);

    // Retirement still finds the streams after the forget.
    expect((yield* Projection.retire(numbers(true, 1), params, { generation: 1 })).streams).toEqual(
      [
        { output: "@streamsy/accepted", id: ids(params.workspace).accepted, result: "removed" },
        { output: "numbers", id: ids(params.workspace).numbers, result: "removed" },
      ],
    );
  }).pipe(Effect.provide(host)),
);

it.effect("inventory lists every generation with its record and stream count", () =>
  Effect.gen(function* () {
    const one = { workspace: "a" };
    const two = { workspace: "b" };

    yield* seed(one.workspace);
    yield* seed(two.workspace);
    yield* Projection.run(numbers(true, 1).at(one));
    yield* Projection.run(numbers(true, 1).at(two));
    yield* Projection.run(numbers(true, 2).at(one));

    expect(yield* Projection.inventory(numbers(true, 2))).toEqual([
      { generation: 1, params: one, record: "live", streams: 2 },
      { generation: 1, params: two, record: "live", streams: 2 },
      { generation: 2, params: one, record: "live", streams: 2 },
    ]);

    yield* Projection.retire(numbers(true, 2), one, { generation: 1, streams: "close" });
    yield* Projection.retire(numbers(true, 2), two, { generation: 1 });

    expect(yield* Projection.inventory({ id: ID })).toEqual([
      { generation: 1, params: one, record: "retired", streams: 2 },
      { generation: 1, params: two, record: "retired", streams: 0 },
      { generation: 2, params: one, record: "live", streams: 2 },
    ]);
    expect(yield* Projection.inventory({ id: "g1" })).toEqual([]);
  }).pipe(Effect.provide(host)),
);

it.effect("a binding that never committed a unit is not listed", () =>
  Effect.gen(function* () {
    const params = { workspace: "never" };

    yield* seed(params.workspace);
    // Created outputs and a failed first unit leave no record.
    yield* Projection.createOutputs(numbers(true, 1).at(params));
    yield* Projection.run(numbers(true, 1, true).at(params)).pipe(Effect.flip);
    yield* Projection.run(numbers(undefined, 2, true).at(params)).pipe(Effect.flip);

    expect(yield* Projection.inventory({ id: ID })).toEqual([]);
    expect(yield* Projection.drop({ id: ID })).toEqual([]);
    // Drop finds nothing, so the created streams stay.
    expect((yield* (yield* Numbers).wire.head(ids(params.workspace).numbers)).closed).toBe(false);
  }).pipe(Effect.provide(host)),
);

const trigger = (id: string, ...rest: string[]) =>
  encodeKey(["streamsy.projection.trigger.v1", id, ...rest]);

/** Two generations, a forgotten binding, marks of each kind, and trigger cursors. */
const dropFixture = Effect.gen(function* () {
  const one = { workspace: "a" };
  const two = { workspace: "b" };
  const records = yield* currentRecords;
  const marks = yield* currentMarks;

  yield* seed(one.workspace);
  yield* seed(two.workspace);
  yield* Projection.run(numbers(true, 1).at(one));
  yield* Projection.run(numbers(undefined, 2).at(one));
  yield* Projection.run(numbers(true, 1).at(two));
  yield* Projection.forget(numbers(true, 1).at(two));

  yield* marks.sleep(ID, canonicalParams(one), 1, (yield* Clock.currentTimeMillis) + 60_000);
  yield* marks.fail(ID, canonicalParams(two), {
    attempts: 3,
    failure: { at: 0, reason: Option.none(), message: "failed" },
    dueAt: Option.none(),
  });
  yield* marks.sleep("g1-numbers-other", canonicalParams(one), 1, 0);

  yield* records.write(trigger(ID, "1", "triggers/a"), '"0"');
  yield* records.write(trigger(ID, "triggers/legacy"), '"0"');
  yield* records.write(trigger("g1-numbers-other", "1", "triggers/a"), '"0"');

  return { one, two, records, marks };
});

const removed = (workspace: string, generation: number) => [
  { output: "@streamsy/accepted", id: ids(workspace, generation).accepted, result: "removed" },
  { output: "numbers", id: ids(workspace, generation).numbers, result: "removed" },
];

it.effect("drop removes every owned stream, then the marks and trigger cursors", () =>
  Effect.gen(function* () {
    const { one, two, records, marks } = yield* dropFixture;
    const wire = (yield* Numbers).wire;

    expect(yield* Projection.drop({ id: ID })).toEqual([
      { generation: 1, params: one, record: "retired", streams: removed(one.workspace, 1) },
      { generation: 1, params: two, record: "retired", streams: removed(two.workspace, 1) },
      { generation: 2, params: one, record: "retired", streams: removed(one.workspace, 2) },
    ]);

    for (const [workspace, generation] of [
      ["a", 1],
      ["b", 1],
      ["a", 2],
    ] as const)
      expect(
        yield* wire.head(ids(workspace, generation).numbers).pipe(Effect.result),
      ).toMatchObject(missing);

    expect(yield* Projection.inventory({ id: ID })).toEqual([
      { generation: 1, params: one, record: "retired", streams: 0 },
      { generation: 1, params: two, record: "retired", streams: 0 },
      { generation: 2, params: one, record: "retired", streams: 0 },
    ]);
    expect(yield* Projection.run(numbers(true, 1).at(one)).pipe(Effect.flip)).toMatchObject({
      reason: { _tag: "RetiredGeneration" },
    });

    expect((yield* marks.summary(ID, yield* Clock.currentTimeMillis)).fresh).toBe(0);
    expect(yield* marks.read(ID, [canonicalParams(one), canonicalParams(two)])).toEqual(new Map());
    expect((yield* marks.read("g1-numbers-other", [canonicalParams(one)])).size).toBe(1);
    expect(yield* records.list(trigger(ID).slice(0, -1))).toEqual([]);
    expect(yield* records.read(trigger("g1-numbers-other", "1", "triggers/a"))).toEqual(
      Option.some('"0"'),
    );

    // A second drop finds the tombstones and has nothing left to clean.
    expect(Array.map(yield* Projection.drop({ id: ID }), ({ record }) => record)).toEqual([
      "already-retired",
      "already-retired",
      "already-retired",
    ]);
  }).pipe(Effect.provide(host)),
);

it.effect("drop with streams close closes the owned streams and keeps their records", () =>
  Effect.gen(function* () {
    const { one } = yield* dropFixture;
    const wire = (yield* Numbers).wire;

    const dropped = yield* Projection.drop({ id: ID }, { streams: "close" });

    expect(
      Array.flatMap(dropped, ({ streams }) => Array.map(streams, ({ result }) => result)),
    ).toEqual(Array.replicate("closed", 6));
    expect((yield* wire.head(ids(one.workspace, 2).numbers)).closed).toBe(true);
    expect(
      Array.map(yield* Projection.inventory({ id: ID }), ({ record, streams }) => ({
        record,
        streams,
      })),
    ).toEqual(Array.replicate({ record: "retired", streams: 2 }, 3));
  }).pipe(Effect.provide(host)),
);
