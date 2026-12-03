import { Streamsy } from "@streamsy/core";
import { expect, it } from "@effect/vitest";
import { Array, Effect, Order, Random, Record, Schema } from "effect";
import { View, type LocalInputChange, type LocalOutputChange } from "../../src/index.ts";
import type { JsonObject } from "../../src/ir/contracts.ts";
import { OutputRelation } from "../../src/output-relation.ts";
import { expressionOf, RelationInternals } from "../../src/relation.ts";
import { compareRowKeys, encodeRowKey } from "../../src/runtime/key.ts";

const Item = Schema.Struct({
  id: Schema.String,
  number: Schema.Finite,
  enabled: Schema.Boolean,
  revision: Schema.Finite,
});

class Catalog extends Streamsy.state<Catalog>()("ViewsTest/KeyOrder", "key-order", {
  collections: { item: { schema: Item, key: "id" } },
}) {}

const items = View.from(Catalog, "item");

// State input keys are strings, so rekey two outputs to exercise the scalar codecs.
const keyed = (relation: typeof items, field: keyof typeof Item.Type): typeof items => ({
  ...relation,
  [RelationInternals]: {
    ...relation[RelationInternals],
    expression: {
      kind: "key",
      input: expressionOf(relation),
      key: { kind: "reference", scope: "row", path: [field] },
    },
  },
});

const definition = View.local({
  id: "row-key-order",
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

const ids = ["\u{10000}", "", "\ud800", "�", "\ud801", ":", "a:", "ab", "a", "20"];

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

const keyOrder = Order.make<string>((left, right) => {
  const order = compareRowKeys(left, right);

  return order < 0 ? -1 : order > 0 ? 1 : 0;
});

/** The rows each view should hold, sorted by encoded key at every read. */
class Oracle {
  readonly views = new Map<string, Map<string, JsonObject>>();

  apply(delta: ReadonlyArray<LocalOutputChange>) {
    for (const change of delta) {
      const rows = this.views.get(change.view) ?? new Map<string, JsonObject>();
      const key = encodeRowKey(change.key);

      if (change.kind === "delete") rows.delete(key);
      else rows.set(key, change.value);
      this.views.set(change.view, rows);
    }
  }

  rows(view: string) {
    const rows = this.views.get(view) ?? new Map<string, JsonObject>();

    return Array.map(Array.sort([...rows.keys()], keyOrder), (key) => rows.get(key)!);
  }
}

it.live("keeps each output in key order as edits arrive and never changes a published array", () =>
  Effect.gen(function* () {
    const host = yield* View.localHost;
    const oracle = new Oracle();

    const circuit = yield* host.transaction(
      definition.open(host, { seed: Array.makeBy(ids.length, (i) => put(i, 0)) }),
    );

    oracle.apply(circuit.seeded);
    const published = circuit.rows();
    const original = structuredClone(published);

    for (const name of Record.keys(published)) expect(published[name]).toEqual(oracle.rows(name));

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
      oracle.apply(delta);
      const actual = circuit.rows();
      const touched = new Set(Array.map(delta, (change) => change.view));

      for (const name of Record.keys(actual)) {
        expect(actual[name]).toEqual(oracle.rows(name));

        // A view that the delta did not touch returns the same array as before.
        if (!touched.has(name)) expect(actual[name]).toBe(previous[name]);
      }

      expect(published).toEqual(original);
      expect(previous).toEqual(earlier);
      previous = actual;
      earlier = structuredClone(actual);
    }
  }).pipe(Random.withSeed("views-rows"), Effect.scoped),
);

const row = (id: string, revision = 0) => ({ id, revision });

it("merges a batch, applies single edits in place and copies a published array first", () => {
  const relation = new OutputRelation();

  relation.update(new Map(Array.map(["c", "a", "b", "d"], (id) => [encodeRowKey(id), row(id)])));
  const seeded = relation.array;
  expect(seeded).toEqual([row("a"), row("b"), row("c"), row("d")]);
  expect(relation.array).toBe(seeded);

  // A delete of a missing key changes nothing, so the published array stays current.
  relation.update(new Map([[encodeRowKey("z"), undefined]]));
  expect(relation.array).toBe(seeded);

  relation.update(new Map([[encodeRowKey("b"), row("b", 1)]]));
  relation.update(new Map([[encodeRowKey("e"), row("e")]]));
  relation.update(new Map([[encodeRowKey("a"), undefined]]));
  const edited = relation.array;
  expect(edited).not.toBe(seeded);
  expect(edited).toEqual([row("b", 1), row("c"), row("d"), row("e")]);
  expect(seeded).toEqual([row("a"), row("b"), row("c"), row("d")]);

  relation.update(
    new Map([
      [encodeRowKey("c"), undefined],
      [encodeRowKey("0"), row("0")],
      [encodeRowKey("d"), row("d", 2)],
    ]),
  );
  expect(relation.array).toEqual([row("0"), row("b", 1), row("d", 2), row("e")]);
  expect(edited).toEqual([row("b", 1), row("c"), row("d"), row("e")]);

  // View.live freezes the published array. The next edit still copies it first.
  const frozen = relation.frozenArray;
  expect(Object.isFrozen(frozen)).toBe(true);
  expect(relation.array).toBe(frozen);
  relation.update(new Map([[encodeRowKey("f"), row("f")]]));
  expect(Object.isFrozen(relation.array)).toBe(false);
  expect(frozen).toEqual([row("0"), row("b", 1), row("d", 2), row("e")]);

  relation.clear();
  expect(relation.array).toEqual([]);
});
