import { Streamsy } from "@streamsy/core";
import {
  CheckpointStore,
  Projection,
  StateTable,
  StateTableBackend,
  Transaction,
} from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import { Array, Effect, Layer, Record } from "effect";
import { SqlClient } from "effect/sql";
import { expect, test } from "vitest";
import {
  makeWorkspaceProjection,
  migrateReadModel,
  projectionStats,
  WIP_LIMIT,
  WorkspaceTable,
} from "./support/projection.ts";
import { Events, type IssueStatus, type WorkspaceEvent, Workspaces } from "./support/schema.ts";
import { issue } from "./support/fixtures.ts";

// The fixture's wip index has the lifecycle of the checkpoint: it is keyed by the generation
// and the workspace, and Commit.transactionWithCleanup deletes a key's rows on forget and
// retire. These tests fold, fold again from zero, and check the WIP count and the WIP limit.
// They run the fixture projection (frontier: true, StateTable.unit) with Projection.run on a
// private in-memory SQLite host, so no runner is left over between the steps.

const host = () =>
  Layer.merge(Layer.effectDiscard(migrateReadModel), StateTableBackend.layerSql).pipe(
    Layer.provideMerge(Layer.mergeAll(CheckpointStore.layer, Transaction.layer)),
    Layer.provideMerge(
      BunStorage.layer(Streamsy.group(Workspaces, Events), { client: { filename: ":memory:" } }),
    ),
  );

const upsert = (id: string, status: IssueStatus): WorkspaceEvent => ({
  txid: `${id}-${status}`,
  changes: [{ op: "upsert", type: "issue", value: issue(id, "p1", status) }],
});

const update = (id: string, status: IssueStatus): WorkspaceEvent => ({
  txid: `${id}-${status}`,
  changes: [{ op: "update", type: "issue", key: id, patch: { status } }],
});

/**
 * The limit binds while the history folds: after i1 is done, i4 moves in. A fold that counts
 * a stale index (i2, i3 and i4 at the limit) refuses i1's first move into in_progress.
 */
const history: ReadonlyArray<WorkspaceEvent> = [
  {
    txid: "p1",
    changes: [
      {
        op: "upsert",
        type: "project",
        value: { id: "p1", name: "p1", description: "", createdAt: "2026-01-01" },
      },
    ],
  },
  upsert("i1", "in_progress"),
  upsert("i2", "in_progress"),
  upsert("i3", "in_progress"),
  upsert("i4", "open"),
  update("i1", "done"),
  update("i4", "in_progress"),
];

const params = { workspaceId: "w" };

const setup = Effect.gen(function* () {
  const events = yield* Events;
  yield* events.create(params);
  yield* (yield* Workspaces).create(params);

  for (const event of history) yield* events.append(params, [event]);
});

const wip = (generation: number) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;

    const rows = yield* sql<{
      readonly issue_id: string;
    }>`SELECT issue_id FROM sync_test_wip WHERE generation = ${generation}
      AND workspace_id = ${params.workspaceId} ORDER BY issue_id`;

    return Array.map(rows, (row) => row.issue_id);
  });

/** The stored status of each issue, and the frontier row's offset for the event stream. */
const stored = Effect.gen(function* () {
  const table = WorkspaceTable.at(params);
  // The table's head lags the last append until the next unit's sync, so sync it here.
  yield* (yield* Transaction).withTransaction(table.sync());
  const issues = yield* table.list("issue");
  const frontier = yield* table.get("frontier", Events.at(params).id);
  const tail = yield* (yield* Events).head(params);

  return {
    status: Record.fromEntries(
      Array.map(issues.rows, (row) => [row.key, row.value.status] as const),
    ),
    frontierAtTail: frontier?.value?.offset === tail.nextOffset,
  };
});

const folded = {
  status: { i1: "done", i2: "in_progress", i3: "in_progress", i4: "in_progress" },
  frontierAtTail: true,
};

const runTest = <A, E>(effect: Effect.Effect<A, E, Layer.Success<ReturnType<typeof host>>>) =>
  effect.pipe(
    // oxlint-disable-next-line effecttsgo/strict-effect-provide -- Each test owns its private SQLite host.
    Effect.provide(host()),
    Effect.runPromise,
  );

test("forget deletes the wip index in the cleanup, and a fold from zero rebuilds it", () =>
  runTest(
    Effect.gen(function* () {
      yield* setup;
      const binding = makeWorkspaceProjection(1).at(params);
      const ignored0 = projectionStats.ignored;

      yield* Projection.run(binding);
      expect(yield* wip(1)).toEqual(["i2", "i3", "i4"]);
      expect(yield* stored).toEqual(folded);
      expect(projectionStats.ignored - ignored0).toBe(0);

      yield* Projection.forget(binding);
      expect(yield* wip(1)).toEqual([]);

      // A fold from zero in the same generation needs empty rows too: forget with no reset
      // folds again over the kept rows (checkpoints.mdx, Forget).
      yield* StateTable.reset(WorkspaceTable.at(params));
      const ignored1 = projectionStats.ignored;
      yield* Projection.run(binding);
      expect(yield* wip(1)).toEqual(["i2", "i3", "i4"]);
      expect(yield* stored).toEqual(folded);
      expect(projectionStats.ignored - ignored1).toBe(0);

      // The limit still binds on the rebuilt index.
      yield* (yield* Events).append(params, [update("i1", "in_progress")]);
      yield* Projection.run(binding);
      expect(yield* wip(1)).toHaveLength(WIP_LIMIT);
      expect(projectionStats.ignored - ignored1).toBe(1);
    }),
  ));

test("Fix a fold: after a reset, a raised generation folds into its own empty index", () =>
  runTest(
    Effect.gen(function* () {
      yield* setup;
      yield* Projection.run(makeWorkspaceProjection(1).at(params));
      expect(yield* wip(1)).toEqual(["i2", "i3", "i4"]);

      // The recipe: stop the runners, reset the State stream, raise the generation, run again.
      yield* StateTable.reset(WorkspaceTable.at(params));
      const ignored0 = projectionStats.ignored;
      const v2 = makeWorkspaceProjection(2);
      yield* Projection.run(v2.at(params));

      // Generation 2 accepted i1's move into in_progress, which generation 1's index refuses.
      expect(yield* wip(2)).toEqual(["i2", "i3", "i4"]);
      expect(yield* stored).toEqual(folded);
      expect(projectionStats.ignored - ignored0).toBe(0);

      // A move the limit allows: i2 leaves, i1 enters again.
      yield* (yield* Events).append(params, [update("i2", "done"), update("i1", "in_progress")]);
      yield* Projection.run(v2.at(params));
      expect(yield* wip(2)).toEqual(["i1", "i3", "i4"]);
      expect(projectionStats.ignored - ignored0).toBe(0);

      // Generation 1's index stays until its retire, and the cleanup deletes it then.
      expect(yield* wip(1)).toEqual(["i2", "i3", "i4"]);
      yield* Projection.retire(v2, params, { generation: 1 });
      expect(yield* wip(1)).toEqual([]);
      expect(yield* wip(2)).toEqual(["i1", "i3", "i4"]);
    }),
  ));
