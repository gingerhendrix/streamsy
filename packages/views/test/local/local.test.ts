import { Streamsy } from "@streamsy/core";
import { expect, it } from "@effect/vitest";
import { Cause, Effect, Exit, Result, Schema } from "effect";
import { View, ViewClosed, ViewDataFault, type LocalInputChange } from "../../src/index.ts";
import { localHosts, withLocalDraft } from "../../src/local-host.ts";
import { memoryStateOf } from "../../src/memory/backend.ts";
import { expressionOf } from "../../src/relation.ts";
import { canonicalJson } from "../../src/runtime/key.ts";

const Item = Schema.Struct({
  id: Schema.String,
  group: Schema.String,
  total: Schema.Finite,
  parentId: Schema.String,
});

class Catalog extends Streamsy.state<Catalog>()("ViewsTest/LocalCatalog", "local-catalog", {
  collections: { item: { schema: Item, key: "id" } },
}) {}

const items = View.from(Catalog, "item");

const all = View.local({ id: "local-catalog", views: { items } });

const put = (
  id: string,
  total: number,
  group = "red",
  parentId = "",
): Extract<LocalInputChange, { readonly kind: "upsert" }> => ({
  state: Catalog.key,
  collection: "item",
  kind: "upsert",
  key: id,
  value: { id, group, total, parentId },
});

const remove = (key: string): LocalInputChange => ({
  state: Catalog.key,
  collection: "item",
  kind: "delete",
  key,
});

it.live("returns keyed seed and apply deltas and reads committed rows in key order", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const aa = put("aa", 1);
      const b = put("b", 2);

      const circuit = yield* host.transaction(
        Effect.gen(function* () {
          const pending = yield* all.open(host, { seed: [aa, b] });
          expect(pending.rows()).toEqual({ items: [] });
          expect(pending.seeded).toEqual([
            { view: "items", kind: "upsert", key: "aa", value: aa.value },
            { view: "items", kind: "upsert", key: "b", value: b.value },
          ]);

          return pending;
        }),
      );

      expect(circuit.rows()).toEqual({ items: [b.value, aa.value] });

      const edited = put("aa", 3);
      expect(yield* host.transaction(circuit.apply([edited, remove("b")]))).toEqual([
        { view: "items", kind: "upsert", key: "aa", value: edited.value },
        { view: "items", kind: "delete", key: "b" },
      ]);
      const before = circuit.rows().items;
      expect(
        yield* host.transaction(
          circuit.apply([edited, { ...b, collection: "ignored" }, { ...b, state: "ignored" }]),
        ),
      ).toEqual([]);
      expect(circuit.rows().items).toBe(before);
      expect(before).toEqual([edited.value]);
    }),
  ),
);

it.live("commits a call made outside a host transaction in its own draft", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const circuit = yield* all.open(host, { seed: [put("a", 1)] });
      expect(circuit.rows()).toEqual({ items: [put("a", 1).value] });

      yield* circuit.apply([put("b", 2), remove("a")]);
      expect(circuit.rows()).toEqual({ items: [put("b", 2).value] });

      expect(yield* circuit.apply([])).toEqual([]);

      yield* circuit.close;
      expect(circuit.rows()).toEqual({ items: [] });
      expect(memoryStateOf(localHosts.get(host)!.backend)?.size).toBe(0);
    }),
  ),
);

it.live("rolls back a call that joins an outer transaction that fails", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const circuit = yield* all.open(host, { seed: [put("a", 1)] });

      const failure = yield* host
        .transaction(
          Effect.gen(function* () {
            yield* circuit.apply([put("b", 2)]);
            yield* host.transaction(circuit.apply([put("c", 3)]));
            expect(circuit.rows()).toEqual({ items: [put("a", 1).value] });

            return yield* Effect.fail("boom" as const);
          }),
        )
        .pipe(Effect.flip);

      expect(failure).toBe("boom");
      expect(circuit.rows()).toEqual({ items: [put("a", 1).value] });

      // The rolled-back rows are gone from the circuit state as well as from its outputs.
      expect(yield* circuit.apply([put("b", 4)])).toEqual([
        { view: "items", kind: "upsert", key: "b", value: put("b", 4).value },
      ]);
    }),
  ),
);

it.live("commits two circuits opened in one outer transaction together", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const [first, second] = yield* host.transaction(
        Effect.gen(function* () {
          const a = yield* all.open(host, { seed: [put("a", 1)] });
          const b = yield* all.open(host, { seed: [put("b", 2)] });
          yield* a.apply([put("c", 3)]);
          expect(a.rows()).toEqual({ items: [] });
          expect(b.rows()).toEqual({ items: [] });

          return [a, b] as const;
        }),
      );

      expect(first.rows()).toEqual({ items: [put("a", 1).value, put("c", 3).value] });
      expect(second.rows()).toEqual({ items: [put("b", 2).value] });
    }),
  ),
);

it.live("dies when a call runs inside another host's transaction", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const other = yield* View.localHost;
      const exit = yield* Effect.exit(other.transaction(all.open(host, { seed: [] })));

      expect(Exit.hasDies(exit)).toBe(true);
    }),
  ),
);

it.live("commits or rolls back multiple circuits together and hides staged rows", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const [first, second] = yield* host.transaction(
        Effect.gen(function* () {
          const a = yield* all.open(host, { seed: [put("a", 1)] });
          const b = yield* all.open(host, { seed: [put("b", 2)] });

          return [a, b] as const;
        }),
      );

      const a = put("a", 10);
      const b = put("b", 20);

      const edits = Effect.gen(function* () {
        yield* first.apply([a]);
        yield* host.transaction(second.apply([b]));
        expect(first.rows().items).toEqual([put("a", 1).value]);
        expect(second.rows().items).toEqual([put("b", 2).value]);
      });

      const rolledBack = yield* Effect.result(
        host.transaction(edits.pipe(Effect.andThen(Effect.fail("rollback")))),
      );

      expect(rolledBack).toEqual(Result.fail("rollback"));
      expect(first.rows().items).toEqual([put("a", 1).value]);
      expect(second.rows().items).toEqual([put("b", 2).value]);

      yield* host.transaction(edits);
      expect(first.rows().items).toEqual([a.value]);
      expect(second.rows().items).toEqual([b.value]);
    }),
  ),
);

it.live("routes a change to both branches of a self-join and applies parameters", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const definition = View.local({
        id: "local-join",
        params: { group: Schema.String },
        views: ({ group }) => ({
          joined: items
            .where((row) => row.group.eq(group))
            .join(
              items.where((row) => row.group.eq("parent")),
              {
                as: "parent",
                on: (row, parent) => row.parentId.eq(parent.id),
              },
            ),
        }),
      });

      const child = put("a", 1, "red", "p");
      const parent = put("p", 2, "parent");
      const seed = [child, parent, put("b", 3, "blue", "p")];
      const circuit = yield* host.transaction(definition.open(host, { group: "red" }, { seed }));

      expect(circuit.rows().joined).toEqual([{ ...child.value, parent: parent.value }]);
      const edited = put("p", 5, "parent");
      yield* host.transaction(circuit.apply([edited]));
      expect(circuit.rows().joined).toEqual([{ ...child.value, parent: edited.value }]);
    }),
  ),
);

it.live("conjoins a list in where into the plan and rows of a.and(b)", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const listed = items.where((row) => [row.total.gte(2), row.group.eq("red")]);
      const chained = items.where((row) => row.total.gte(2).and(row.group.eq("red")));
      const single = items.where((row) => [row.total.gte(2)]);
      expect(canonicalJson(expressionOf(listed))).toBe(canonicalJson(expressionOf(chained)));
      expect(canonicalJson(expressionOf(single))).toBe(
        canonicalJson(expressionOf(items.where((row) => row.total.gte(2)))),
      );

      const definition = View.local({ id: "local-where-list", views: { listed, chained } });
      const seed = [put("a", 1), put("b", 2), put("c", 3, "blue"), put("d", 4)];
      const circuit = yield* host.transaction(definition.open(host, { seed }));
      expect(circuit.rows().listed).toEqual([put("b", 2).value, put("d", 4).value]);
      expect(circuit.rows().listed).toEqual(circuit.rows().chained);
    }),
  ),
);

it.live("fails a join whose alias names a field of a left row", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      // The left row type is a union, so `as` sees only the shared fields and accepts "note".
      const noted = items.select((row) => ({
        id: row.id,
        group: row.group,
        total: row.total,
        parentId: row.parentId,
        note: row.group,
      }));

      const definition = View.local({
        id: "local-join-alias",
        views: {
          joined: items.concat(noted).join(items, {
            as: "note",
            on: (row, parent) => row.parentId.eq(parent.id),
          }),
        },
      });

      const seed = [put("a", 1, "red", "p"), put("p", 2, "parent")];
      const result = yield* Effect.result(host.transaction(definition.open(host, { seed })));
      expect(Result.isFailure(result) && result.failure).toBeInstanceOf(ViewDataFault);
      expect(Result.isFailure(result) && result.failure).toMatchObject({
        reason: {
          _tag: "AliasShadowsField",
          alias: "note",
          message: 'join alias "note" is a field of the left row',
        },
      });
    }),
  ),
);

it.live("recovers a typed circuit fault inside the draft and commits the other circuit", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const requirePositive = View.fn("local/require-positive", 1, (total: number) => {
        if (total < 0) throw new TypeError("negative local total");

        if (total === 0) throw new Error("local operator failed");

        return total;
      });

      const strict = View.local({
        id: "local-strict",
        views: {
          checked: items.select((item) => ({ total: requirePositive(item.total) })),
        },
      });

      const a = put("a", 1);
      const b = put("b", 2);
      const good = yield* host.transaction(all.open(host, { seed: [a] }));
      const bad = yield* host.transaction(strict.open(host, { seed: [b] }));

      yield* host.transaction(
        Effect.gen(function* () {
          yield* good.apply([put("a", 3)]);
          const result = yield* Effect.result(bad.apply([put("b", -1)]));
          expect(Result.isFailure(result) && result.failure).toBeInstanceOf(ViewDataFault);
          expect(Result.isFailure(result) && result.failure).toMatchObject({
            view: "checked",
            operator: "project/0",
            key: "b",
            reason: {
              _tag: "FunctionFailed",
              fn: "local/require-positive",
              version: 1,
              message: "View.fn local/require-positive version 1 threw: negative local total",
              cause: new TypeError("negative local total"),
            },
          });
          // Any throw of a View.fn is a FunctionFailed reason, not only a TypeError.
          const thrown = yield* Effect.result(bad.apply([put("b", 0)]));
          expect(Result.isFailure(thrown) && thrown.failure).toMatchObject({
            _tag: "ViewDataFault",
            reason: {
              _tag: "FunctionFailed",
              message: "View.fn local/require-positive version 1 threw: local operator failed",
              cause: new Error("local operator failed"),
            },
          });

          // Reapplying the committed row to the failed circuit sees no change.
          expect(yield* bad.apply([b])).toEqual([]);
          expect(good.rows().items).toEqual([a.value]);
        }),
      );

      expect(good.rows().items).toEqual([put("a", 3).value]);
      expect(bad.rows().checked).toEqual([{ total: 2 }]);

      const mismatched = yield* Effect.result(
        host.transaction(bad.apply([{ ...b, key: "wrong" }])),
      );

      expect(Result.isFailure(mismatched) && mismatched.failure).toBeInstanceOf(ViewDataFault);
      yield* host.transaction(bad.apply([put("b", 4)]));
      expect(bad.rows().checked).toEqual([{ total: 4 }]);
      expect(good.rows().items).toEqual([put("a", 3).value]);
    }),
  ),
);

it.live("rolls back close and clears the backend namespace on commit", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const a = put("a", 1);
      const circuit = yield* host.transaction(all.open(host, { seed: [a] }));
      const memory = memoryStateOf(localHosts.get(host)!.backend);
      expect(memory?.size).toBe(1);

      const failure = yield* Effect.result(
        host.transaction(
          Effect.gen(function* () {
            yield* circuit.close;
            const result = yield* Effect.result(circuit.apply([]));
            expect(Result.isFailure(result) && result.failure).toMatchObject({
              _tag: "ViewClosed",
              id: "local-catalog",
              message: "Local Views circuit local-catalog is closed",
            });
            expect(circuit.rows().items).toEqual([a.value]);

            return yield* Effect.fail("rollback close");
          }),
        ),
      );

      expect(failure).toEqual(Result.fail("rollback close"));
      expect(memory?.size).toBe(1);
      expect(yield* host.transaction(circuit.apply([a]))).toEqual([]);

      yield* host.transaction(circuit.close);
      expect(memory?.size).toBe(0);
      expect(circuit.rows().items).toEqual([]);
      const result = yield* Effect.result(host.transaction(circuit.apply([])));
      expect(Result.isFailure(result) && result.failure).toBeInstanceOf(ViewClosed);
    }),
  ),
);

it.live("invalidates circuits when open rolls back or the host scope closes", () =>
  Effect.gen(function* () {
    const escaped = yield* Effect.scoped(
      Effect.gen(function* () {
        const host = yield* View.localHost;
        const a = put("a", 1);

        const rolledBack = yield* Effect.flip(
          host.transaction(
            Effect.gen(function* () {
              const pending = yield* all.open(host, { seed: [a] });

              return yield* Effect.fail(pending);
            }),
          ),
        );

        if (Schema.is(ViewClosed)(rolledBack) || Schema.is(ViewDataFault)(rolledBack))
          return yield* rolledBack;
        expect(rolledBack.rows().items).toEqual([]);
        const result = yield* Effect.result(host.transaction(rolledBack.apply([a])));
        expect(Result.isFailure(result) && result.failure).toBeInstanceOf(ViewClosed);

        const circuit = yield* host.transaction(all.open(host, { seed: [a] }));
        expect(circuit.rows().items).toEqual([a.value]);

        return { host, circuit };
      }),
    );

    expect(escaped.circuit.rows().items).toEqual([]);
    const result = yield* Effect.result(escaped.host.transaction(escaped.circuit.apply([])));
    expect(Result.isFailure(result) && result.failure).toBeInstanceOf(ViewClosed);
  }),
);

class Counters extends Streamsy.state<Counters>()("ViewsTest/LocalCounters", "local-counters", {
  collections: {
    counter: {
      schema: Schema.Struct({ slot: Schema.Finite, at: Schema.DateTimeUtcFromString }),
      key: "slot",
    },
  },
}) {}

it("builds keyed changes from encoded rows without encoding them", () => {
  const row = { slot: 7, at: "2026-12-02T00:00:00.000Z" };
  const change = View.upsert(Counters, "counter", row);

  expect(change).toEqual({
    state: Counters.key,
    collection: "counter",
    kind: "upsert",
    key: "7",
    value: row,
  });
  expect(change.value).toBe(row);
  expect(View.remove(Counters, "counter", 7)).toEqual({
    state: Counters.key,
    collection: "counter",
    kind: "delete",
    key: "7",
  });
  expect(View.upsert(Catalog, "item", { id: "a", group: "red", total: 1, parentId: "" })).toEqual(
    put("a", 1),
  );
});

it.live("applies changes built with View.upsert and View.remove", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;
      const a = View.upsert(Catalog, "item", { id: "a", group: "red", total: 1, parentId: "" });
      const b = View.upsert(Catalog, "item", { id: "b", group: "red", total: 2, parentId: "" });
      const circuit = yield* host.transaction(all.open(host, { seed: [a, b] }));

      yield* host.transaction(circuit.apply([View.remove(Catalog, "item", "a")]));
      expect(circuit.rows()).toEqual({ items: [b.value] });
    }),
  ),
);

it.live("takes params typed by any schema and never decodes them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const above = View.local({
        id: "local-schema-params",
        // A decode of 1 would fail this check. Local params are never decoded.
        params: { minimum: Schema.Finite.check(Schema.isGreaterThan(100)) },
        views: ({ minimum }) => ({ items: items.where((row) => row.total.gt(minimum)) }),
      });

      const circuit = yield* above.open(host, { minimum: 1 }, { seed: [put("a", 1), put("b", 2)] });
      expect(circuit.rows()).toEqual({ items: [put("b", 2).value] });
    }),
  ),
);

it.live("keeps a defect in a local call a defect", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const exit = yield* Effect.exit(
        withLocalDraft(host, "local-defect", () => Effect.die(new Error("operator bug"))),
      );

      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      expect(Exit.isFailure(exit) && Cause.hasFails(exit.cause)).toBe(false);
    }),
  ),
);
