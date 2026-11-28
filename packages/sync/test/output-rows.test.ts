import { Streamsy } from "@streamsy/core";
import { View, type LocalInputChange } from "@streamsy/views";
import { Array, Effect, Random, Record, Schema } from "effect";
import { expect, test } from "vitest";
import { Sync } from "../src/index.ts";

const Item = Schema.Struct({
  id: Schema.String,
  number: Schema.Finite,
  enabled: Schema.Boolean,
  revision: Schema.Finite,
});

class Catalog extends Streamsy.state<Catalog>()("SyncTest/KeyOrder", "key-order", {
  params: {},
  collections: { item: { schema: Item, key: "id" } },
}) {}

const items = View.from(Catalog, "item");

// State input keys are strings, so rekey two outputs to exercise the scalar codecs.
const keyed = (relation: typeof items, field: keyof typeof Item.Type): typeof items => ({
  ...relation,
  expression: {
    kind: "key",
    input: relation.expression,
    key: { kind: "reference", scope: "row", path: [field] },
  },
});

const query = Sync.query({
  name: "row-key-parity",
  args: {},
  views: {
    strings: items,
    numbers: keyed(items, "number"),
    booleans: keyed(
      items.where((row) => row.number.lt(0)),
      "enabled",
    ),
    composite: items
      .groupBy((row) => ({ enabled: row.enabled, number: row.number, id: row.id }))
      .aggregate((row) => ({ revision: View.sum(row.revision) })),
  },
});

const ids = ["\u{10000}", "\ue000", "\ud800", "\ufffd", "\ud801", ":", "a:", "ab", "a", "20"];

const put = (index: number, revision: number): Extract<LocalInputChange, { kind: "upsert" }> => {
  const id = ids[index]!;

  return {
    state: Catalog.key,
    collection: "item",
    key: id,
    kind: "upsert",
    value: { id, number: index - 2, enabled: index % 2 === 0, revision },
  };
};

test("incremental views keep the circuit's order and never change a published array", () =>
  Effect.gen(function* () {
    const host = yield* View.localHost;

    const circuit = yield* host.transaction(
      query.open(
        host,
        {},
        Array.makeBy(ids.length, (i) => put(i, 0)),
      ),
    );

    const published = circuit.snapshotRows(circuit.seeded);
    const original = structuredClone(published);
    expect(published).toEqual(circuit.rows());
    let previous = published;
    let earlier = original;

    for (let step = 1; step <= 100; step++) {
      const changes: LocalInputChange[] = [];

      for (let i = 0; i < 4; i++) {
        const index = yield* Random.nextIntBetween(0, ids.length - 1);
        const upsert = put(index, step);

        changes.push(
          (yield* Random.nextBoolean)
            ? upsert
            : {
                state: upsert.state,
                collection: upsert.collection,
                key: upsert.key,
                kind: "delete",
              },
        );
      }

      const delta = yield* host.transaction(circuit.apply(changes));
      const actual = circuit.snapshotRows(delta);
      expect(actual).toEqual(circuit.rows());

      const touched = new Set(Array.map(delta, (change) => change.view));

      // Only the views a delta touched publish a new array. The others keep the previous one.
      for (const name of Record.keys(actual))
        if (touched.has(name)) expect(actual[name]).not.toBe(previous[name]);
        else expect(actual[name]).toBe(previous[name]);

      expect(published).toEqual(original);
      expect(previous).toEqual(earlier);
      previous = actual;
      earlier = structuredClone(actual);
    }
  }).pipe(Random.withSeed("sync-rows"), Effect.scoped, Effect.runPromise));
