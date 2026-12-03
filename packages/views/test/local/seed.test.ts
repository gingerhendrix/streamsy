import { expect, it } from "@effect/vitest";
import { Effect, Result, Schema } from "effect";
import { View, type LocalInputChange, type ParameterExpressions } from "../../src/index.ts";
import { makeLocal } from "../../src/local.ts";
import { orders, Shop } from "../circuit/support/shop.ts";

const put = (
  id: string,
  customerId: string,
): Extract<LocalInputChange, { readonly kind: "upsert" }> => ({
  state: Shop.key,
  collection: "order",
  kind: "upsert",
  key: id,
  value: { orderId: id, customerId, total: 2 },
});

const params = { ...Shop.paramCodecs, customerId: Schema.String };

const values = { shop: "local-seed", customerId: "c1" };

it.live(
  "drops rejected rows before the engine and returns the unfiltered seed's keyed output",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const evaluated = new Map<string, number>();

        const customerMatches = View.fn(
          "local/customer-matches",
          1,
          (id: string, customer: string, selected: string) => {
            evaluated.set(id, (evaluated.get(id) ?? 0) + 1);

            return customer === selected;
          },
        );

        const definition = {
          id: "local-filtered-seed",
          params,
          views: ({ customerId }: ParameterExpressions<typeof params>) => ({
            matching: orders.where((row) =>
              customerMatches(row.orderId, row.customerId, customerId),
            ),
            totals: orders
              .where((row) => row.customerId.eq("c2"))
              .groupBy((row) => ({ customerId: row.customerId }))
              .aggregate(() => ({ count: View.count() })),
          }),
        };

        const filtered = View.local(definition);
        const unfiltered = makeLocal(definition, "unfiltered");
        const host = yield* View.localHost;
        const keep = put("o1", "c1");
        const keepForOtherView = put("o2", "c2");
        const drop = put("o3", "c3");
        const seed = [keep, keepForOtherView, drop];

        const first = yield* host.transaction(filtered.open(host, values, { seed }));
        expect([...evaluated]).toEqual([
          ["o1", 2],
          ["o2", 2],
          ["o3", 1],
        ]);

        evaluated.clear();
        const second = yield* host.transaction(unfiltered.open(host, values, { seed }));
        expect([...evaluated]).toEqual([
          ["o1", 1],
          ["o2", 1],
          ["o3", 1],
        ]);
        expect(first.seeded).toEqual(second.seeded);
        expect(first.rows()).toEqual(second.rows());
        expect(first.rows()).toEqual({
          matching: [keep.value],
          totals: [{ customerId: "c2", count: 1 }],
        });

        const nowMatches = put("o3", "c1");
        const firstDelta = yield* host.transaction(first.apply([nowMatches]));
        const secondDelta = yield* host.transaction(second.apply([nowMatches]));
        expect(firstDelta).toEqual(secondDelta);
        expect(first.rows()).toEqual(second.rows());
      }),
    ),
);

it.live("keeps every seed row if any consumer reads the unfiltered source", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const definition = View.local({
        id: "local-full-source",
        params,
        views: ({ customerId }) => ({
          matching: orders.where((row) => row.customerId.eq(customerId)),
          all: orders,
        }),
      });

      const match = put("o1", "c1");
      const other = put("o2", "c2");

      const circuit = yield* host.transaction(
        definition.open(host, values, { seed: [match, other] }),
      );

      expect(circuit.rows()).toEqual({ matching: [match.value], all: [match.value, other.value] });
    }),
  ),
);

it.live("keeps unevaluable or incorrectly keyed rows for the engine to report", () =>
  Effect.scoped(
    Effect.gen(function* () {
      let evaluations = 0;

      const rejects = View.fn("local/rejects", 1, (customerId: string): boolean => {
        evaluations++;

        if (customerId === "bad") throw new TypeError("invalid customer");

        return false;
      });

      const definition = View.local({
        id: "local-seed-faults",
        params: Shop.paramCodecs,
        views: { orders: orders.where((row) => rejects(row.customerId)) },
      });

      const host = yield* View.localHost;
      const invalid = put("invalid", "bad");

      const result = yield* Effect.result(
        host.transaction(definition.open(host, values, { seed: [invalid] })),
      );

      expect(evaluations).toBe(2);
      expect(Result.isFailure(result) && result.failure).toMatchObject({
        _tag: "ViewDataFault",
        reason: {
          _tag: "FunctionFailed",
          message: expect.stringContaining("threw: invalid customer"),
          cause: new TypeError("invalid customer"),
        },
      });

      const badKey = { ...put("expected", "c1"), key: "actual" };

      const mismatched = yield* Effect.result(
        host.transaction(definition.open(host, values, { seed: [badKey] })),
      );

      expect(Result.isFailure(mismatched) && mismatched.failure).toMatchObject({
        _tag: "ViewDataFault",
        operator: "source",
        reason: { _tag: "KeyMismatch" },
      });
    }),
  ),
);

it.live("preserves last-write semantics if a seed repeats a key", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const host = yield* View.localHost;

      const definition = View.local({
        id: "local-duplicate-seed",
        params,
        views: ({ customerId }) => ({
          orders: orders.where((row) => row.customerId.eq(customerId)),
        }),
      });

      const seed = [put("o1", "c1"), put("o1", "c2")];
      const circuit = yield* host.transaction(definition.open(host, values, { seed }));
      expect(circuit.seeded).toEqual([]);
      expect(circuit.rows().orders).toEqual([]);
    }),
  ),
);
