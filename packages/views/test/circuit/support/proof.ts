import { Array, Effect, Order as EffectOrder, Record, Stream } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, type Offset } from "@streamsy/core";
import { Projection, StateTable } from "@streamsy/projection";
import { View } from "../../../src/index.ts";
import { compilePlan } from "../../../src/relation.ts";
import { keyExpression } from "../../../src/expression.ts";
import { fullRecompute } from "../../support/full-recompute.ts";
import type { JsonObject } from "../../../src/ir/contracts.ts";
import { canonicalJson } from "../../../src/runtime/key.ts";
import { Shop, Results, Table, circuit, views, type Order, type Customer } from "./shop.ts";

export interface Billing {
  readonly rowsRead: number;
  readonly rowsWritten: number;
}

export interface Measure {
  readonly reset: () => void;
  readonly read: () => Billing;
}

const unmeasured: Measure = { reset: () => {}, read: () => ({ rowsRead: 0, rowsWritten: 0 }) };

/** Identical proof on Bun and DO SQLite; only the host Layer changes. */
export const proof = Effect.fn("ViewsTest.proof")(function* (measure: Measure = unmeasured) {
  const sql = yield* SqlClient.SqlClient;
  yield* View.migrate(sql);
  yield* StateTable.migrate(sql);
  const input = yield* Shop;
  const output = yield* Results;
  const params = { shop: "proof" };
  yield* input.create(params);
  const orderRows = new Map<string, typeof Order.Type>();
  const customerRows = new Map<string, typeof Customer.Type>();
  const binding = circuit().at(params);
  const outputParams = { ...params, generation: binding.generation };
  let offset: Offset | undefined;
  const units: { name: string; billing: Billing; outputChanges: number; txids: string[] }[] = [];

  const check = Effect.gen(function* () {
    yield* Projection.run(Table.at(outputParams));
    const sources: Record<string, { key: string; row: JsonObject }[]> = {};
    sources[JSON.stringify([Shop.key, "order"])] = Array.map([...orderRows], ([key, row]) => ({
      key,
      row,
    }));
    sources[JSON.stringify([Shop.key, "customer"])] = Array.map(
      [...customerRows],
      ([key, row]) => ({ key, row }),
    );

    for (const [name, relation] of Record.toEntries(views)) {
      const plan = compilePlan(name, {
        kind: "key",
        input: relation.expression,
        key: keyExpression(Results.collections[name].key),
      });

      const expected = fullRecompute({ plan, sources });
      const actual = (yield* Table.at(outputParams).list(name)).rows;

      const expectedRows = Array.sort(
        Array.map(expected.rows, ({ row }) => canonicalJson(row)),
        EffectOrder.String,
      );

      const actualRows = Array.sort(
        Array.map(actual, ({ value }) => canonicalJson(value)),
        EffectOrder.String,
      );

      if (JSON.stringify(expectedRows) !== JSON.stringify(actualRows))
        throw new Error(`Oracle mismatch in ${name}`);
    }
  });

  const run = (name: string) =>
    Effect.gen(function* () {
      measure.reset();
      const result = yield* Projection.run(binding, { limit: 1 });
      const billing = measure.read();

      if (result.units !== 1) throw new Error(`${name}: expected exactly one unit`);

      const batches = yield* output
        .read(outputParams, offset === undefined ? {} : { offset })
        .pipe(Stream.runCollect);

      const changes = Array.flatMap(batches, (batch) => batch.items);
      offset = batches.at(-1)?.nextOffset ?? offset;

      const txids = [
        ...new Set(
          Array.map(changes, (change) =>
            "type" in change ? (change.headers.txid ?? "missing") : "control",
          ),
        ),
      ];

      if (txids.length !== 1 || txids[0] === "missing")
        throw new Error(`${name}: output changes do not share one txid`);

      const keys = Array.map(changes, (change) =>
        "type" in change ? JSON.stringify([change.type, change.key]) : "control",
      );

      if (new Set(keys).size !== keys.length)
        throw new Error(`${name}: output changes are not coalesced`);
      units.push({ name, billing, outputChanges: changes.length, txids });
      yield* check;
      const saved = yield* Projection.read(binding);

      if (saved.offsets[Shop.key] !== result.offsets[Shop.key])
        throw new Error("Checkpoint mismatch");
    });

  const customers = Array.makeBy(10, (i) => ({
    customerId: `c${i}`,
    name: `Customer ${i}`,
    tier: i % 2 === 0 ? "gold" : "silver",
  }));

  const orders = Array.makeBy(100, (i) => {
    const row = {
      orderId: `o${String(i).padStart(3, "0")}`,
      customerId: `c${Math.floor(i / 10)}`,
      total: i + 1,
    };

    if (i === 1) return { ...row, parentOrderId: "o000" };

    if (i === 2) return { ...row, parentOrderId: "o001" };

    return row;
  });

  for (const row of customers) customerRows.set(row.customerId, row);

  for (const row of orders) orderRows.set(row.orderId, row);
  yield* input.append(
    params,
    DurableState.changes(Shop.at(params), {}, [
      ...Array.map(customers, (row) => DurableState.upsert("customer", row)),
      ...Array.map(orders, (row) => DurableState.upsert("order", row)),
    ]),
  );
  yield* run("load");
  const order = { orderId: "o000", customerId: "c0", total: 250, parentOrderId: "external" };
  orderRows.set(order.orderId, order);
  yield* input.append(
    params,
    DurableState.changes(Shop.at(params), {}, [DurableState.upsert("order", order)]),
  );
  yield* run("single-order");
  const customer = { customerId: "c0", name: "Renamed", tier: "gold" };
  customerRows.set(customer.customerId, customer);
  yield* input.append(
    params,
    DurableState.changes(Shop.at(params), {}, [DurableState.upsert("customer", customer)]),
  );
  yield* run("customer-rename");
  const updated = Array.map(orders, (row) => ({ ...row, total: row.total + 500 }));

  for (const row of updated) orderRows.set(row.orderId, row);
  yield* input.append(
    params,
    DurableState.changes(
      Shop.at(params),
      {},
      Array.map(updated, (row) => DurableState.upsert("order", row)),
    ),
  );
  yield* run("100-changes");
  // No-op upserts advance the checkpoint but append nothing.
  const before = yield* output.head(outputParams);
  yield* input.append(
    params,
    DurableState.changes(
      Shop.at(params),
      {},
      Array.map(updated, (row) => DurableState.upsert("order", row)),
    ),
  );
  const noop = yield* Projection.run(binding);
  const after = yield* output.head(outputParams);

  if (before.nextOffset !== after.nextOffset || noop.units !== 1)
    throw new Error("No-op output was appended");

  // Replay the retained inputs, including the reparent and its later retraction.
  const rebuilt = circuit(2).at(params);
  yield* Projection.run(rebuilt);
  const rebuiltTable = Table.at({ ...params, generation: rebuilt.generation });
  yield* Projection.run(rebuiltTable);
  const original = yield* Table.at(outputParams).list("lineage");
  const replayed = yield* rebuiltTable.list("lineage");

  if (original.rows.length !== 3 || canonicalJson(original.rows) !== canonicalJson(replayed.rows))
    throw new Error("Closure replay differs from the incremental generation");

  return {
    units,
    rows: { goldOrder: 50, customerTotals: 10, topOrder: 30, lineage: 3 },
    noopUnits: noop.units,
  };
});
