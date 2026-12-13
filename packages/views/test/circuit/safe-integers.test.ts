import { expect, it } from "@effect/vitest";
import { Array, Effect } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState } from "@streamsy/core";
import { Projection } from "@streamsy/projection";
import { View } from "../../src/index.ts";
import { host } from "./support/host.ts";
import { Shop, circuit } from "./support/shop.ts";

const params = { shop: "safe-integers" };

const customers = Array.makeBy(4, (i) => ({
  customerId: `c${i}`,
  name: `Customer ${i}`,
  tier: i % 2 === 0 ? "gold" : "silver",
}));

const orders = Array.makeBy(12, (i) => {
  const row = { orderId: `o${String(i).padStart(2, "0")}`, customerId: `c${i % 4}`, total: i + 1 };

  if (i === 1) return { ...row, parentOrderId: "o00" };

  return row;
});

/** Two units of the circuit on Bun SQLite, then the rows it saved. */
const twoUnits = Effect.gen(function* () {
  yield* View.migrate;
  const input = yield* Shop;
  yield* input.at(params).create();
  const binding = circuit().at(params);
  yield* input
    .at(params)
    .append(
      DurableState.changes(Shop, [
        ...Array.map(customers, (row) => DurableState.upsert("customer", row)),
        ...Array.map(orders, (row) => DurableState.upsert("order", row)),
      ]),
    );
  const first = yield* Projection.run(binding, { limit: 1 });
  yield* input
    .at(params)
    .append(
      DurableState.changes(Shop, [
        DurableState.upsert("order", { orderId: "o00", customerId: "c0", total: 250 }),
        DurableState.upsert("customer", { customerId: "c1", name: "Renamed", tier: "gold" }),
        DurableState.remove("order", "o05"),
      ]),
    );
  const second = yield* Projection.run(binding, { limit: 1 });
  const sql = yield* SqlClient.SqlClient;
  const probe = yield* sql<{ readonly n: number | bigint }>`SELECT 1 AS n`;

  return {
    units: [first.units, second.units],
    saved: yield* View.saved(binding),
    appInteger: probe[0]?.n,
  };
}).pipe(Effect.scoped);

// The app's SafeIntegers setting applies to its own queries, not to the circuit's own rows.
it.live("a circuit on Bun SQLite saves the same rows when the fiber sets SafeIntegers", () =>
  Effect.gen(function* () {
    // oxlint-disable-next-line effecttsgo/strict-effect-provide -- Each run builds its own SQLite host.
    const plain = yield* twoUnits.pipe(Effect.provide(host));

    const safe = yield* twoUnits.pipe(
      Effect.provideService(SqlClient.SafeIntegers, true),
      // oxlint-disable-next-line effecttsgo/strict-effect-provide -- Each run builds its own SQLite host.
      Effect.provide(host),
    );

    expect(plain.units).toEqual([1, 1]);
    expect(plain.saved.rows.customerTotals.length).toBeGreaterThan(0);
    // The setting reaches the app's own query, so the circuit ran under it.
    expect(plain.appInteger).toBe(1);
    expect(safe.appInteger).toBe(1n);
    expect(safe.units).toEqual(plain.units);
    expect(safe.saved).toEqual(plain.saved);
  }),
);
