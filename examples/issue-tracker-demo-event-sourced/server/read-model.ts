import { DurableState } from "@streamsy/core";
import type { Issue } from "@streamsy/issue-tracker-demo-contract/state-schema";
import { Commit, Projection, StateTable } from "@streamsy/projection";
import { Array, Effect, Match, Record, Schema } from "effect";
import { WorkspaceEvent, commentRow, issueAfter, projectRow, type IssueEvent } from "./events.ts";
import { WorkspaceEvents, Workspaces } from "./streams.ts";

/** Issue rows by id. A rename or a status change needs the whole row to upsert. */
export interface IssueRows {
  readonly [issueId: string]: Issue;
}

export type RowChange = DurableState.Change<typeof Workspaces.collections>;

/**
 * Each change carries the event's time and txid, so `awaitTxId` in the browser
 * confirms a write when its row lands, as it does in the base app.
 */
const headers = (event: WorkspaceEvent) => ({
  headers: { timestamp: event.at, txid: event.txid },
});

/** The issue rows and the State changes after one event. */
export function project(
  issues: IssueRows,
  event: WorkspaceEvent,
): readonly [IssueRows, ReadonlyArray<RowChange>] {
  return Match.valueTags(event, {
    ProjectCreated: (created) =>
      [issues, [DurableState.upsert("project", projectRow(created), headers(created))]] as const,
    IssueCreated: (created) => projectIssue(issues, created),
    IssueRenamed: (renamed) => projectIssue(issues, renamed),
    IssueStatusChanged: (changed) => projectIssue(issues, changed),
    CommentAdded: (added) =>
      [issues, [DurableState.upsert("comment", commentRow(added), headers(added))]] as const,
  });
}

function projectIssue(
  issues: IssueRows,
  event: IssueEvent,
): readonly [IssueRows, ReadonlyArray<RowChange>] {
  const row = issueAfter(issues[event.issueId], event);

  if (row === undefined) return [issues, []];

  return [{ ...issues, [row.id]: row }, [DurableState.upsert("issue", row, headers(event))]];
}

const isIssueEvent = WorkspaceEvent.isAnyOf(["IssueCreated", "IssueRenamed", "IssueStatusChanged"]);

/** The ids of the issues that the events create or edit, once each. */
export const issueIds = (events: ReadonlyArray<WorkspaceEvent>): ReadonlyArray<string> =>
  Array.dedupe(Array.map(Array.filter(events, isIssueEvent), (event) => event.issueId));

/**
 * The State changes of one unit. `issues` holds the stored rows that the events
 * name. The fold adds the unit's own writes on top, so an `IssueRenamed` sees an
 * `IssueCreated` earlier in the same unit.
 */
export function projectBatch(
  issues: IssueRows,
  events: ReadonlyArray<WorkspaceEvent>,
): ReadonlyArray<RowChange> {
  const changes: RowChange[] = [];
  let overlay = issues;

  for (const event of events) {
    const [next, written] = project(overlay, event);
    overlay = next;
    changes.push(...written);
  }

  return changes;
}

/** The Workspaces stream as SQLite rows: the issue rows the read model reads back. */
export const WorkspaceTable = StateTable.define(Workspaces);

/**
 * The read model of each workspace. It folds the event stream into the base
 * app's rows and appends them to `Workspaces`, the State stream that the
 * browser reads.
 *
 * The rows it reads live in SQL, not in checkpoint state, so the checkpoint
 * holds offsets and `null` however many issues there are. Each unit first
 * applies `Workspaces` from the table's head to its tail (the rows of earlier
 * units), then reads the issues that the batch names. `Commit.transaction`
 * runs the unit in the storage owner's transaction, so the appended rows, the
 * table and the checkpoint commit together. A retry after a crash starts from
 * the last committed checkpoint and does not write a row twice.
 */
export const readModel = Projection.mapAccumBatch({
  id: "issue-tracker-rows",
  commit: Commit.transaction,
  params: { workspaceId: Schema.String },
  inputs: { events: WorkspaceEvents },
  outputs: { workspace: Workspaces },
  state: { schema: Schema.Null, initial: null },
  mapAccumBatch: (state, batch, unit) =>
    Effect.gen(function* () {
      const table = WorkspaceTable.at({ workspaceId: unit.params.workspaceId });

      yield* table.sync();
      const events = batch.events.items;
      const ids = issueIds(events);

      const stored =
        ids.length === 0 ? new Map<string, Issue>() : (yield* table.getMany("issue", ids)).rows;

      return [state, { workspace: projectBatch(Record.fromEntries(stored), events) }] as const;
    }),
});
