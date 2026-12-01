import { layer } from "@effect/vitest";
import { expect } from "vitest";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql";
import { DurableState, StorageOwner, Streamsy } from "@streamsy/core";
import { BunStorage } from "@streamsy/storage/bun";
import { CheckpointStore, Projection, StateTable } from "@streamsy/projection";
import { Facts, Table, Workspace } from "./support/fold-by-key.ts";

// The rows live on the SQL storage owner's client, beside the streams and checkpoints.
const host = Layer.effectDiscard(StateTable.migrate).pipe(
  Layer.provideMerge(
    CheckpointStore.layer.pipe(
      Layer.provideMerge(
        BunStorage.layer(Streamsy.group(Facts, Workspace), { client: { filename: ":memory:" } }),
      ),
    ),
  ),
);

const workspace = { workspace: "main" };

const rejected = {
  _tag: "ProjectionFault",
  reason: { _tag: "UnsupportedComposition" },
  isRetryable: false,
};

const rows = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  return {
    rows: yield* sql`SELECT * FROM streamsy_state_rows ORDER BY row_key`,
    heads: yield* sql`SELECT * FROM streamsy_state_heads`,
  };
});

const seedRow = Effect.gen(function* () {
  const state = yield* Workspace;
  yield* state.at(workspace).create();
  yield* state
    .at(workspace)
    .append(DurableState.changes(Workspace, [DurableState.upsert("sum", { id: "a", count: 5 })]));
});

layer(host, { buildPerTest: true })((it) => {
  it.effect("StateTable.migrate creates the row tables on the owner's client", () =>
    Effect.gen(function* () {
      yield* StateTable.migrate;
      expect(yield* rows).toEqual({ rows: [], heads: [] });
    }),
  );

  it.effect("StateTable rejects sync outside the owner's transaction", () =>
    Effect.gen(function* () {
      const owner = yield* StorageOwner;
      const table = Table.at(workspace);

      yield* seedRow;
      yield* owner.withTransaction(table.sync());
      const before = yield* rows;
      expect(before.rows).toHaveLength(1);

      yield* (yield* Workspace)
        .at(workspace)
        .append(
          DurableState.changes(Workspace, [DurableState.upsert("sum", { id: "b", count: 1 })]),
        );
      expect(yield* table.sync().pipe(Effect.flip)).toMatchObject(rejected);
      expect(yield* rows).toEqual(before);

      // A table run opens the owner's transaction itself.
      yield* Projection.run(table);
      expect((yield* rows).rows).toHaveLength(2);
    }),
  );
});
