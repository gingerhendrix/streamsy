import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Array, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, Streamsy } from "@streamsy/core";
import { BunStorage } from "@streamsy/storage/bun";
import { CheckpointStore, Projection, StateTable } from "@streamsy/projection";
import { Facts, Table, Workspace } from "./support/fold-by-key.ts";

const host = Layer.effectDiscard(StateTable.migrate).pipe(
  Layer.provideMerge(
    CheckpointStore.layer.pipe(
      Layer.provideMerge(
        BunStorage.layer(Streamsy.group(Facts, Workspace), { client: { filename: ":memory:" } }),
      ),
    ),
  ),
);

const params = { workspace: "safe-integers" };

const sum = (id: string, count: number) => DurableState.upsert("sum", { id, count });

// Two snapshots, so the head's epoch passes 1 and each snapshot end drops the older rows.
const groups = [
  [sum("old", 1), sum("kept", 2)],
  [DurableState.snapshotStart(), sum("kept", 3)],
  [sum("new", 4), DurableState.snapshotEnd()],
  [DurableState.snapshotStart(), sum("kept", 5), sum("new", 6)],
  [DurableState.snapshotEnd(), sum("after", 7)],
] as const;

// The app's SafeIntegers setting applies to its own queries, not to the table's head reads.
layer(host)((it) => {
  it.effect("StateTable on Bun SQLite applies snapshots when the fiber sets SafeIntegers", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      expect(yield* sql<{ readonly n: bigint }>`SELECT 1 AS n`).toEqual([{ n: 1n }]);
      const state = yield* Workspace;
      const table = Table.at(params);
      const address = Workspace.address(params);
      yield* state.at(params).create();
      let expected = DurableState.materialized(address);

      for (const entries of groups) {
        const changes = DurableState.changes(address, entries);
        expected = DurableState.materialize(expected, changes);
        yield* state.at(params).append(changes);
        yield* Projection.run(table);
        expect(
          new Map(Array.map((yield* table.list("sum")).rows, ({ key, value }) => [key, value])),
        ).toEqual(expected.rows.sum);
      }

      expect(
        yield* sql<{
          readonly epoch: bigint;
          readonly snapshot_open: bigint;
        }>`SELECT epoch, snapshot_open FROM streamsy_state_heads`,
      ).toEqual([{ epoch: 2n, snapshot_open: 0n }]);
    }).pipe(Effect.provideService(SqlClient.SafeIntegers, true)),
  );
});
