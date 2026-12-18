/* oxlint-disable effecttsgo/strict-effect-provide -- Each test allocates an isolated memory owner. */
import { expect, it } from "@effect/vitest";
import { Array, Effect, Option, Schema } from "effect";
import { DurableState, Streamsy, Frontier } from "@streamsy/core";
import { ZERO_OFFSET } from "@streamsy/core/internal";
import { Projection } from "@streamsy/projection";
import { View } from "../../src/index.ts";
import { memoryDump, memoryHost } from "../support/memory.ts";

const Row = Schema.Struct({ id: Schema.String, score: Schema.Finite });

const rowCollection = { schema: Row, key: "id" } as const;

const params = { generation: Schema.FiniteFromString };

class Events extends Streamsy.json<Events>()("Views/FrontierEvents", "views/frontier/events", {
  schema: Schema.Struct({
    ...Row.fields,
    action: Schema.Literals(["set", "remove", "noop"]),
  }),
}) {}

class Rows extends Streamsy.state<Rows>()("Views/FrontierRows", "views/frontier/rows", {
  collections: { row: rowCollection, reflected: Frontier.collection },
}) {}

class Results extends Streamsy.state<Results>()(
  "Views/FrontierResults",
  "views/frontier/results/:generation",
  {
    params,
    collections: { row: rowCollection, position: Frontier.collection },
  },
) {}

class Plain extends Streamsy.state<Plain>()(
  "Views/FrontierPlain",
  "views/frontier/plain/:generation",
  {
    params,
    collections: { row: rowCollection },
  },
) {}

class Duplicate extends Streamsy.state<Duplicate>()(
  "Views/FrontierDuplicate",
  "views/frontier/duplicate/:generation",
  {
    params,
    collections: { row: rowCollection, position: Frontier.collection, extra: Frontier.collection },
  },
) {}

class Routed extends Streamsy.state<Routed>()(
  "Views/FrontierRouted",
  "views/frontier/routed/:id/:generation",
  {
    params: { ...params, id: Schema.String },
    collections: { row: rowCollection, position: Frontier.collection },
  },
) {}

const events = Events.address();

const rows = Rows.address();

const results = Results.address({ generation: 1 });

const plain = Plain.address({ generation: 1 });

const host = memoryHost(Streamsy.group(Events, Rows, Results, Plain));

const first = Projection.emit({
  id: "circuit-frontier-upstream",
  inputs: { events: Events },
  outputs: { rows: Rows },
  frontier: true,
  emit: ({ item }) => {
    const { action, id, score } = item;

    if (action === "noop") return {};

    return {
      rows: [
        action === "set"
          ? DurableState.upsert("row", { id, score })
          : DurableState.remove("row", id),
      ],
    };
  },
}).singleton;

const reflected = View.from(Rows, "reflected");

const view = View.from(Rows, "row").select((row) => ({
  id: row.id,
  score: row.score.add(row.score),
}));

const definition = {
  id: "circuit-frontier",
  params: {},
  output: Projection.perGeneration(Results, "generation"),
  views: { row: view },
};

const circuit = View.circuit({ ...definition, frontier: true }).singleton;

const create = Effect.gen(function* () {
  yield* (yield* Events).singleton.create();
  yield* (yield* Rows).singleton.create();
  yield* (yield* Results).at({ generation: 1 }).create();
});

it.live(
  "appends forwarded and direct frontier rows after the circuit rows, with the same unit txid",
  () =>
    Effect.gen(function* () {
      yield* create;

      const { offset } = yield* (yield* Events).singleton.append([
        { action: "set", id: "a", score: 3 },
      ]);

      yield* Projection.run(first);
      const head = yield* (yield* Rows).singleton.head();
      const output = yield* Results;
      let appends = 0;

      yield* Projection.run(circuit).pipe(
        Effect.provideService(Results, {
          ...output,
          wire: {
            ...output.wire,
            append: (id, input) => {
              appends += 1;

              return output.wire.append(id, input);
            },
          },
        }),
      );
      expect(appends).toBe(1);
      const { items } = yield* output.at({ generation: 1 }).collect();

      const txid = Option.getOrUndefined(Array.findFirst(items, DurableState.isUpsert))?.headers
        .txid;

      expect(txid).toBeTruthy();
      expect(items).toEqual(
        DurableState.changes(results, [
          DurableState.upsert("row", { id: "a", score: 6 }, { headers: { txid } }),
          DurableState.upsert("position", { stream: events.id, offset }, { headers: { txid } }),
          DurableState.upsert(
            "position",
            { stream: rows.id, offset: head.offset },
            { headers: { txid } },
          ),
        ]),
      );
    }).pipe(Effect.provide(host)),
);

it.live(
  "writes a frontier-only unit, taking the highest offset per source without feeding frontier rows to views",
  () =>
    Effect.gen(function* () {
      yield* create;
      const higher = { stream: "input-a", offset: "00000000000000F1" };
      const lower = { stream: higher.stream, offset: "0000000000000010" };
      const other = { stream: "input-b", offset: "0000000000000001" };

      const tail = yield* (yield* Rows).singleton.append(
        DurableState.changes(rows, [
          DurableState.upsert("reflected", higher),
          DurableState.upsert("reflected", other),
          DurableState.upsert("reflected", lower),
          DurableState.upsert("reflected", { stream: rows.id, offset: ZERO_OFFSET }),
        ]),
      );

      const downstream = View.circuit({
        ...definition,
        frontier: true,
        views: {
          row: view.concat(reflected.select((row) => ({ id: row.stream, score: View.literal(1) }))),
        },
      }).singleton;

      yield* Projection.run(downstream);
      const { items } = yield* (yield* Results).at({ generation: 1 }).collect();

      const txid = Option.getOrUndefined(Array.findFirst(items, DurableState.isUpsert))?.headers
        .txid;

      expect(txid).toBeTruthy();
      expect(items).toEqual(
        DurableState.changes(results, [
          DurableState.upsert("position", higher, { headers: { txid } }),
          DurableState.upsert("position", other, { headers: { txid } }),
          DurableState.upsert(
            "position",
            { stream: rows.id, offset: tail.offset },
            { headers: { txid } },
          ),
        ]),
      );
    }).pipe(Effect.provide(host)),
);

it.live("publishes the rows covered by every forwarded frontier in a seeded chain", () =>
  Effect.gen(function* () {
    yield* create;
    let seed = 7;

    const random = () => {
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;

      return seed / 4294967296;
    };

    const expected = new Map<string, typeof Row.Type>();
    const expectedAt = new Map<string, ReadonlyMap<string, typeof Row.Type>>();
    const actions = ["set", "remove", "noop"] as const;
    let lastWrite: string = ZERO_OFFSET;

    for (let step = 0; step < 300; step++) {
      const roll = random();

      if (roll < 0.6) {
        const action = actions[Math.floor(random() * actions.length)] ?? "noop";
        const id = `row-${Math.floor(random() * 12)}`;
        const score = Math.floor(random() * 100);
        const receipt = yield* (yield* Events).singleton.append([{ action, id, score }]);

        if (action === "set") expected.set(id, { id, score: score * 2 });

        if (action === "remove") expected.delete(id);

        expectedAt.set(receipt.offset, new Map(expected));
        lastWrite = receipt.offset;
      } else if (roll < 0.8) yield* Projection.run(first);
      else yield* Projection.run(circuit);
    }

    yield* Projection.run(first);
    yield* Projection.run(circuit);

    const { items } = yield* (yield* Results).at({ generation: 1 }).collect();
    let folded = DurableState.materialized(results);
    let lastForwarded: string = ZERO_OFFSET;
    let forwarded = 0;

    for (const item of items) {
      folded = DurableState.materialize(folded, [item]);

      if (!DurableState.isUpsert(item) || item.type !== "position") continue;
      const { stream, offset } = item.value;

      if (stream !== events.id) continue;

      expect(folded.rows.row).toEqual(expectedAt.get(offset));
      expect(offset > lastForwarded).toBe(true);
      lastForwarded = offset;
      forwarded += 1;
    }

    expect(forwarded).toBeGreaterThan(1);
    expect(lastForwarded).toBe(lastWrite);
    expect(folded.rows.position.get(rows.id)?.offset).toBe(
      (yield* (yield* Rows).singleton.head()).offset,
    );
  }).pipe(Effect.provide(host)),
);

it("requires fixed outputs with at most one frontier collection", () => {
  expect(() =>
    View.circuit({
      ...definition,
      frontier: true,
      output: Projection.perGeneration(Routed, "generation", { routeBy: ["id"] }),
      views: { row: View.routed(view, { by: (row) => ({ id: row.id }) }) },
    }),
  ).toThrow(new RangeError("frontier does not support routed outputs"));
  expect(() =>
    View.circuit({
      ...definition,
      frontier: true,
      output: Projection.perGeneration(Plain, "generation"),
    }),
  ).toThrow(new RangeError("frontier requires a fixed State output with a frontier collection"));
  expect(() =>
    View.circuit({
      ...definition,
      frontier: true,
      output: Projection.perGeneration(Duplicate, "generation"),
    }),
  ).toThrow(new RangeError("frontier output output declares more than one frontier collection"));
});

it("reserves the frontier output collection only when enabled", () => {
  expect(() =>
    View.circuit({
      ...definition,
      frontier: true,
      views: { ...definition.views, position: reflected },
    }),
  ).toThrow(
    `views.position: A view cannot target frontier collection ${Results.key}/position (frontier-collection-target)`,
  );
  expect(() => View.circuit(definition)).toThrow(
    `views.position: Missing view for output collection ${Results.key}/position (missing-output-view)`,
  );
  expect(() =>
    View.circuit({ ...definition, views: { ...definition.views, position: reflected } }),
  ).not.toThrow();
});

it.live("keeps ordinary circuit output and the relation plan hash when the option is omitted", () =>
  Effect.gen(function* () {
    yield* create;
    yield* (yield* Plain).at({ generation: 1 }).create();
    yield* (yield* Events).singleton.append([{ action: "set", id: "a", score: 3 }]);
    yield* Projection.run(first);

    const ordinary = View.circuit({
      ...definition,
      id: "circuit-frontier-ordinary",
      output: Projection.perGeneration(Plain, "generation"),
    }).singleton;

    yield* Projection.run(ordinary);
    const { items } = yield* (yield* Plain).at({ generation: 1 }).collect();

    const txid = Option.getOrUndefined(Array.findFirst(items, DurableState.isUpsert))?.headers.txid;

    expect(items).toEqual(
      DurableState.changes(plain, [
        DurableState.upsert("row", { id: "a", score: 6 }, { headers: { txid } }),
      ]),
    );

    const hashes = Array.map((yield* memoryDump).circuits, ({ plan_hash }) => plan_hash);
    expect(hashes).toEqual(["4e62da30"]);
    yield* Projection.run(circuit);
    expect(Array.map((yield* memoryDump).circuits, ({ plan_hash }) => plan_hash)).toEqual([
      hashes[0],
      hashes[0],
    ]);
  }).pipe(Effect.provide(host)),
);

class Progress extends Frontier.stream<Progress>()(
  "Views/FrontierProgress",
  "views/frontier/progress",
) {}

const value = (stream: string, at: string) => ({
  type: "stream",
  key: stream,
  value: { stream, offset: at },
  headers: { operation: "upsert" },
});

it.live("writes forwarded and direct frontier rows to a frontier stream", () =>
  Effect.gen(function* () {
    yield* create;
    yield* (yield* Progress).singleton.create();

    const { offset } = yield* (yield* Events).singleton.append([
      { action: "set", id: "a", score: 3 },
    ]);

    yield* Projection.run(first);
    const head = yield* (yield* Rows).singleton.head();

    const bound = View.circuit({
      ...definition,
      id: "circuit-frontier-stream",
      output: Projection.perGeneration(Plain, "generation"),
      frontier: Progress,
    }).singleton;

    yield* (yield* Plain).at({ generation: 1 }).create();
    yield* Projection.run(bound);

    expect((yield* (yield* Progress).singleton.collect()).items).toEqual([
      value(events.id, offset),
      value(rows.id, head.offset),
    ]);
    expect(
      Array.filter(
        (yield* (yield* Plain).at({ generation: 1 }).collect()).items,
        DurableState.isUpsert,
      ),
    ).toEqual([expect.objectContaining({ type: "row", value: { id: "a", score: 6 } })]);
  }).pipe(Effect.provide(memoryHost(Streamsy.group(Events, Rows, Results, Plain, Progress)))),
);
