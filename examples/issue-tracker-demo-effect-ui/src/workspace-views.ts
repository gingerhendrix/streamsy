import type { Query } from "@effect/ui";
import { Streamsy } from "@streamsy/core";
import { Live } from "@streamsy/sync/effect-ui";
import { View } from "@streamsy/views";
import { Array, Record, Schema } from "effect";
import {
  Comment,
  Issue,
  IssueStatus,
  Project,
} from "@streamsy/issue-tracker-demo-contract/state-schema";

// The base server declares the same route and schemas in server/streams.ts.
// Its module also loads Bun storage, so declare the browser route here.
export class Workspaces extends Streamsy.state<Workspaces>()(
  "IssueTrackerDemo/Workspaces",
  "workspace/:workspaceId",
  {
    params: { workspaceId: Schema.String },
    collections: {
      project: { schema: Project, key: "id" },
      issue: { schema: Issue, key: "id" },
      comment: { schema: Comment, key: "id" },
    },
  },
) {}

const projects = View.from(Workspaces, "project");

const issues = View.from(Workspaces, "issue");

const comments = View.from(Workspaces, "comment");

export const workspaceStreams = Streamsy.group(Workspaces);

export class Workspace extends Live.Query<Workspace>()("issues/Workspace", {
  args: Workspaces.paramCodecs,
  views: {
    projects,
    visibleIssues: issues.join(projects, {
      as: "project",
      on: (issue, project) => issue.projectId.eq(project.id),
    }),
    comments,
    commentCountByIssue: comments
      .groupBy((comment) => ({ issueId: comment.issueId }))
      .aggregate(() => ({ count: View.count() })),
    issueCountByProject: issues
      .groupBy((issue) => ({ projectId: issue.projectId }))
      .aggregate(() => ({ count: View.count() })),
    statusCounts: issues
      .groupBy((issue) => ({ projectId: issue.projectId, status: issue.status }))
      .aggregate(() => ({ count: View.count() })),
  },
}) {}

export type WorkspaceResult = Query.Query.Success<typeof Workspace>;

export const Counts = Schema.Struct({
  issueCountByProject: Schema.Record(Schema.String, Schema.Int),
  commentCountByIssue: Schema.Record(Schema.String, Schema.Int),
  statusCounts: Schema.Array(
    Schema.Struct({ projectId: Schema.String, status: IssueStatus, count: Schema.Int }),
  ),
});

export type Counts = typeof Counts.Type;

export const emptyCounts: Counts = {
  issueCountByProject: {},
  commentCountByIssue: {},
  statusCounts: [],
};

export const countsOf = (rows: WorkspaceResult["rows"]): Counts => ({
  issueCountByProject: Record.fromEntries(
    Array.map(rows.issueCountByProject, ({ projectId, count }) => [projectId, count] as const),
  ),
  commentCountByIssue: Record.fromEntries(
    Array.map(rows.commentCountByIssue, ({ issueId, count }) => [issueId, count] as const),
  ),
  statusCounts: rows.statusCounts,
});
