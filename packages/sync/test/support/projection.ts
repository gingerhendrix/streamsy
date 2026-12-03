import { StorageFault } from "@streamsy/core";
import { Projection, ProjectionFault, StateTable, type ProjectionKey } from "@streamsy/projection";
import { Array, Effect, Predicate, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Events, Workspaces } from "./schema.ts";

// Events -> Workspaces. The projection is the authority on rows, and writes a frontier row
// `{ stream, offset }` last in every unit, as frontier.ts in the projected sync spike does.
//
// The rows it reads live in SQL, not in checkpoint state. WorkspaceTable indexes the
// Workspaces stream that this projection writes, and StateTable.unit opens it for each unit:
// it applies the stream from the table's head to its tail (the previous units' rows), reads
// the rows the batch names, and lets later events see earlier events' writes. The
// `sync_test_wip` table lists the in_progress issues of each project for the WIP limit.
// Both are written in the unit's transaction, so they commit with the rows and the
// checkpoint, and the checkpoint holds offsets only.
//
// The wip table has the lifecycle of the checkpoint. Its rows are keyed by the checkpoint
// key (`unit.generation` and the workspace param), so a raised generation ("Fix a fold")
// starts with an empty index. The `cleanup` of `transaction: true` deletes the key's rows on
// Projection.forget and Projection.retire, so a fold from zero rebuilds the index rather than
// counting the old one. StateTable.unit gives no signal when `sync` clears the rows.
//
// Needs a SQLite host: StateTable.migrate and migrateReadModel run at server start.

/** WIP limit, as in the API vision: at most 3 in_progress issues per project. */
export const WIP_LIMIT = 3;

type Row = Readonly<Record<string, Schema.Json>>;

type Collections = typeof Workspaces.collections;

/** The wip table's project column: the row's projectId as JSON, so any Json value compares as `===` did. */
const projectOf = (projectId: Schema.Json | undefined) =>
  // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- A plain Json value as a SQL key.
  JSON.stringify(projectId ?? null);

export interface ProjectionStats {
  units: number;
  events: number;
  rowsWritten: number;
  /** Changes that wrote no row because the row did not change. */
  unchanged: number;
  /** Changes the projection refused: an update or delete of a missing row, or a WIP breach. */
  ignored: number;
  /** Time inside the handler, summed over units. The kernel's checkpoint and append are outside it. */
  handlerMs: number;
  /** Wall-clock marks of the last unit's handler, for the read-model bench. */
  lastHandler: { start: number; end: number };
  /** Table model only: time in `StateTable.unit` (create and `sync()`), in `load`, and in the wip table, summed over units. */
  syncMs: number;
  readMs: number;
  wipMs: number;
}

export const projectionStats: ProjectionStats = {
  units: 0,
  events: 0,
  rowsWritten: 0,
  unchanged: 0,
  ignored: 0,
  handlerMs: 0,
  lastHandler: { start: 0, end: 0 },
  syncMs: 0,
  readMs: 0,
  wipMs: 0,
};

/** The Workspaces stream as SQLite rows. */
export const WorkspaceTable = StateTable.define(Workspaces);

/** Create the StateTable index and the wip table. Run once at host startup. */
export const migrateReadModel = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* StateTable.migrate;
  yield* sql`CREATE TABLE IF NOT EXISTS sync_test_wip (
    generation INTEGER NOT NULL,
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    issue_id TEXT NOT NULL,
    PRIMARY KEY (generation, workspace_id, project_id, issue_id)
  ) WITHOUT ROWID`;
});

const timed = <A, E, R>(effect: Effect.Effect<A, E, R>, add: (ms: number) => void) =>
  Effect.suspend(() => {
    const t0 = performance.now();

    return Effect.ensuring(
      effect,
      Effect.sync(() => add(performance.now() - t0)),
    );
  });

const addWip = (ms: number) => {
  projectionStats.wipMs += ms;
};

const collections = ["project", "issue", "comment"] as const;

type Collection = (typeof collections)[number];

const isCollection = (type: string): type is Collection => Array.contains(collections, type);

/** Delete the wip rows of one checkpoint key, in the owner's transaction on forget and retire. */
const cleanup = (key: ProjectionKey) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`DELETE FROM sync_test_wip WHERE generation = ${key.generation}
      AND workspace_id = ${key.params.workspaceId ?? ""}`;
  }).pipe(
    Effect.mapError(
      (cause) =>
        new ProjectionFault({
          phase: "checkpoint",
          reason: new StorageFault({
            operation: "test.cleanup",
            message: "Cannot clear the wip index",
            isRetryable: cause.isRetryable,
            cause,
          }),
        }),
    ),
  );

/** The projection at a generation. The tests raise it for "Fix a fold". */
export const makeWorkspaceProjection = (generation = 1) =>
  Projection.mapAccumBatch({
    id: "workspace-table",
    generation,
    params: Workspaces.paramCodecs,
    inputs: { events: Events },
    outputs: { rows: Workspaces },
    transaction: true,
    cleanup,
    frontier: true,
    // No row state: the checkpoint holds offsets and this null.
    state: { schema: Schema.Null, initial: null },
    mapAccumBatch: (state, batch, unit) =>
      Effect.gen(function* () {
        const t0 = performance.now();
        const { workspaceId } = unit.params;
        const sql = yield* SqlClient.SqlClient;

        const rows = yield* timed(StateTable.unit(WorkspaceTable.at({ workspaceId })), (ms) => {
          projectionStats.syncMs += ms;
        });

        // One read for each collection, not one for each event.
        const keys: Record<Collection, Set<string>> = {
          project: new Set(),
          issue: new Set(),
          comment: new Set(),
        };

        for (const event of batch.events.items)
          for (const change of event.changes) {
            const key = change.op === "upsert" ? change.value.id : change.key;

            if (Predicate.isString(key) && isCollection(change.type)) keys[change.type].add(key);
          }

        yield* timed(
          Effect.forEach(collections, (collection) => rows.load(collection, keys[collection])),
          (ms) => {
            projectionStats.readMs += ms;
          },
        );

        const inProgress = (projectId: Schema.Json | undefined) =>
          timed(
            sql<{
              readonly n: number;
            }>`SELECT count(*) AS n FROM sync_test_wip WHERE generation = ${unit.generation}
            AND workspace_id = ${workspaceId} AND project_id = ${projectOf(projectId)}`,
            addWip,
          ).pipe(Effect.map((found) => found[0]?.n ?? 0));

        /** Keep sync_test_wip equal to the in_progress issues of the rows this unit writes. */
        const track = (id: string, before: Row | undefined, after: Row | undefined) =>
          timed(
            Effect.gen(function* () {
              if (before?.status === "in_progress")
                yield* sql`DELETE FROM sync_test_wip WHERE generation = ${unit.generation}
                AND workspace_id = ${workspaceId} AND project_id = ${projectOf(before.projectId)} AND issue_id = ${id}`;

              if (after?.status === "in_progress")
                yield* sql`INSERT INTO sync_test_wip (generation, workspace_id, project_id, issue_id)
                VALUES (${unit.generation}, ${workspaceId}, ${projectOf(after.projectId)}, ${id}) ON CONFLICT DO NOTHING`;
            }),
            addWip,
          );

        for (const event of batch.events.items) {
          projectionStats.events++;
          const headers = { headers: { txid: event.txid } };

          for (const change of event.changes) {
            const key = change.op === "upsert" ? change.value.id : change.key;

            if (!Predicate.isString(key)) throw new Error("Expected a string row key");

            if (!isCollection(change.type)) throw new Error(`Unknown collection ${change.type}`);
            const type = change.type;
            const base: Row | undefined = yield* rows.get(type, key);

            if (change.op === "delete") {
              if (!(yield* rows.remove(type, key, headers))) {
                projectionStats.ignored++;
                continue;
              }

              if (type === "issue") yield* track(key, base, undefined);
              continue;
            }

            if (change.op === "update" && base === undefined) {
              projectionStats.ignored++;
              continue;
            }

            const row: Row = change.op === "upsert" ? change.value : { ...base, ...change.patch };

            // A move into in_progress past the WIP limit is refused here, after the API accepted the event.
            if (
              type === "issue" &&
              row.status === "in_progress" &&
              base?.status !== "in_progress" &&
              (yield* inProgress(row.projectId)) >= WIP_LIMIT
            ) {
              projectionStats.ignored++;
              continue;
            }

            // SAFETY: the fixture server emits rows of the declared State collections, and the
            // upsert encodes the row against the collection schema.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- A dynamic fixture dispatches against the State declarations.
            const value = row as Collections[typeof type]["schema"]["Type"];

            if (!(yield* rows.upsert(type, value, headers))) {
              projectionStats.unchanged++;
              continue;
            }

            if (type === "issue") yield* track(key, base, row);
          }
        }

        const out = rows.changes();
        projectionStats.units++;
        const t1 = performance.now();
        projectionStats.handlerMs += t1 - t0;
        projectionStats.lastHandler = { start: t0, end: t1 };
        projectionStats.rowsWritten += out.length;

        return [state, { rows: out }] as const;
      }),
  });

export const workspaceProjection = makeWorkspaceProjection();
