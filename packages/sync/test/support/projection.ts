import { DurableState } from "@streamsy/core";
import { Commit, Projection, StateTable } from "@streamsy/projection";
import { Array, Effect, Predicate, Record, Schema } from "effect";
import { SqlClient } from "effect/sql";
import { Events, Workspaces } from "./schema.ts";

// Events -> Workspaces. The projection is the authority on rows, and writes a frontier row
// `{ stream, offset }` last in every unit, as frontier.ts in the projected sync spike does.
//
// The rows it reads live in SQL, not in checkpoint state. WorkspaceTable indexes the
// Workspaces stream that this projection writes: each unit first applies the stream from the
// table's head to its tail (the previous units' rows), then reads the rows the batch names.
// The `sync_test_wip` table lists the in_progress issues of each project for the WIP limit.
// Both are written in the unit's transaction (Commit.transaction), so they commit with the
// rows and the checkpoint, and the checkpoint holds offsets only.
//
// Needs a SQLite host: StateTable.migrate and migrateReadModel run at server start.

/** WIP limit, as in the API vision: at most 3 in_progress issues per project. */
export const WIP_LIMIT = 3;

type Row = Readonly<Record<string, Schema.Json>>;

type Entry = DurableState.Entry<typeof Workspaces.collections>;

const ck = (type: string, key: string) => `${type}\u0000${key}`;

/** JSON with sorted keys: a row read back from the table has the schema's key order, an event's row has its own. */
const canonical = (row: Row) =>
  // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- A structural comparison of plain rows.
  JSON.stringify(Record.fromEntries(Array.sort(Record.toEntries(row), byKey)));

const byKey = (a: readonly [string, unknown], b: readonly [string, unknown]) =>
  a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;

/** The wip table's project column: the row's projectId as JSON, so any Json value compares as `===` did. */
const projectOf = (projectId: Schema.Json | undefined) =>
  // oxlint-disable-next-line effecttsgo/prefer-schema-over-json -- A plain Json value as a SQL key.
  JSON.stringify(projectId ?? null);

const same = (a: Row | undefined, b: Row | undefined) =>
  a !== undefined && b !== undefined && canonical(a) === canonical(b);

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
  /** Table model only: time in `sync()`, in `getMany`, and in the wip table, summed over units. */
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
  yield* StateTable.migrate(sql);
  yield* sql`CREATE TABLE IF NOT EXISTS sync_test_wip (
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    issue_id TEXT NOT NULL,
    PRIMARY KEY (workspace_id, project_id, issue_id)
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

export const workspaceProjection = Projection.mapAccumBatch({
  id: "workspace-table",
  params: Workspaces.paramCodecs,
  inputs: { events: Events },
  outputs: { rows: Workspaces },
  commit: Commit.transaction,
  frontier: true,
  // No row state: the checkpoint holds offsets and this null.
  state: { schema: Schema.Null, initial: null },
  mapAccumBatch: (state, batch, unit) =>
    Effect.gen(function* () {
      const t0 = performance.now();
      const { workspaceId } = unit.params;
      const sql = yield* SqlClient.SqlClient;
      const table = WorkspaceTable.at({ workspaceId });

      yield* timed(table.sync(), (ms) => {
        projectionStats.syncMs += ms;
      });

      // The rows this unit reads, then its own writes on top, so later events see earlier ones.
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

      const rows = new Map<string, Row | undefined>();

      yield* timed(
        Effect.forEach(collections, (collection) =>
          Effect.gen(function* () {
            if (keys[collection].size === 0) return;
            const found = yield* table.getMany(collection, [...keys[collection]]);

            for (const [key, value] of found.rows) rows.set(ck(collection, key), value);
          }),
        ),
        (ms) => {
          projectionStats.readMs += ms;
        },
      );

      const inProgress = (projectId: Schema.Json | undefined) =>
        timed(
          sql<{
            readonly n: number;
          }>`SELECT count(*) AS n FROM sync_test_wip WHERE workspace_id = ${workspaceId} AND project_id = ${projectOf(projectId)}`,
          addWip,
        ).pipe(Effect.map((found) => found[0]?.n ?? 0));

      /** Keep sync_test_wip equal to the in_progress issues of the rows this unit writes. */
      const track = (id: string, before: Row | undefined, after: Row | undefined) =>
        timed(
          Effect.gen(function* () {
            if (before?.status === "in_progress")
              yield* sql`DELETE FROM sync_test_wip WHERE workspace_id = ${workspaceId}
                AND project_id = ${projectOf(before.projectId)} AND issue_id = ${id}`;

            if (after?.status === "in_progress")
              yield* sql`INSERT INTO sync_test_wip (workspace_id, project_id, issue_id)
                VALUES (${workspaceId}, ${projectOf(after.projectId)}, ${id}) ON CONFLICT DO NOTHING`;
          }),
          addWip,
        );

      const out: Entry[] = [];

      for (const event of batch.events.items) {
        projectionStats.events++;
        const headers = { headers: { txid: event.txid } };

        for (const change of event.changes) {
          const key = change.op === "upsert" ? change.value.id : change.key;

          if (!Predicate.isString(key)) throw new Error("Expected a string row key");
          const id = ck(change.type, key);
          const base = rows.get(id);

          if (change.op === "delete") {
            if (base === undefined) {
              projectionStats.ignored++;
              continue;
            }

            rows.set(id, undefined);

            if (change.type === "issue") yield* track(key, base, undefined);
            // SAFETY: the fixture server emits changes for the declared State collections.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- A dynamic fixture dispatches against the State declarations.
            out.push(DurableState.remove(change.type, key, headers) as Entry);
            continue;
          }

          if (change.op === "update" && base === undefined) {
            projectionStats.ignored++;
            continue;
          }

          const row: Row = change.op === "upsert" ? change.value : { ...base, ...change.patch };

          // A move into in_progress past the WIP limit is refused here, after the API accepted the event.
          if (
            change.type === "issue" &&
            row.status === "in_progress" &&
            base?.status !== "in_progress" &&
            (yield* inProgress(row.projectId)) >= WIP_LIMIT
          ) {
            projectionStats.ignored++;
            continue;
          }

          if (same(base, row)) {
            projectionStats.unchanged++;
            continue;
          }

          rows.set(id, row);

          if (change.type === "issue") yield* track(key, base, row);
          // SAFETY: the fixtures pair each collection with a row of that collection.
          // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The projection's append encodes against the declared State schema.
          out.push(DurableState.upsert(change.type, row, headers) as Entry);
        }
      }

      projectionStats.units++;
      const t1 = performance.now();
      projectionStats.handlerMs += t1 - t0;
      projectionStats.lastHandler = { start: t0, end: t1 };
      projectionStats.rowsWritten += out.length;

      return [state, { rows: out }] as const;
    }),
});
