import { Schema } from "effect";
import { Streamsy, Frontier } from "@streamsy/core";
import { View, type TypedExpression } from "@streamsy/views";

// Copied from @streamsy/issue-tracker-demo-contract/state-schema (not on npm), as in the B1 spike.
export const Project = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  description: Schema.String,
  createdAt: Schema.String,
});

export const IssueStatus = Schema.Literals(["open", "in_progress", "done"]);

export type IssueStatus = typeof IssueStatus.Type;

export const Issue = Schema.Struct({
  id: Schema.String,
  projectId: Schema.String,
  title: Schema.String,
  status: IssueStatus,
  createdAt: Schema.String,
  updatedAt: Schema.String,
  updatedBy: Schema.optionalKey(Schema.String),
});

export type Issue = typeof Issue.Type;

export const Comment = Schema.Struct({
  id: Schema.String,
  issueId: Schema.String,
  author: Schema.String,
  body: Schema.String,
  createdAt: Schema.String,
});

const params = { workspaceId: Schema.String };

/** One change in a write event. `update` carries only the fields the user changed. */
export const EventChange = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("upsert"),
    type: Schema.String,
    value: Schema.Record(Schema.String, Schema.Json),
  }),
  Schema.Struct({
    op: Schema.Literal("update"),
    type: Schema.String,
    key: Schema.String,
    patch: Schema.Record(Schema.String, Schema.Json),
  }),
  Schema.Struct({ op: Schema.Literal("delete"), type: Schema.String, key: Schema.String }),
]);

export type EventChange = typeof EventChange.Type;

/** A mutation's event. The projection decides what it does to the rows. */
export const WorkspaceEvent = Schema.Struct({
  txid: Schema.String,
  changes: Schema.Array(EventChange),
});

export type WorkspaceEvent = typeof WorkspaceEvent.Type;

/** The stream a mutation appends to. The client never reads it. */
export class Events extends Streamsy.json<Events>()(
  "IssueTrackerDemo/Events",
  "events/:workspaceId",
  {
    params,
    schema: WorkspaceEvent,
  },
) {}

// Demo B's Workspaces State class (src/workspace-views.ts), plus a frontier
// collection. The projection writes it; no view reads it.
export class Workspaces extends Streamsy.state<Workspaces>()(
  "IssueTrackerDemo/Workspaces",
  "workspace/:workspaceId",
  {
    params,
    collections: {
      project: { schema: Project, key: "id" },
      issue: { schema: Issue, key: "id" },
      comment: { schema: Comment, key: "id" },
      frontier: Frontier.collection,
    },
  },
) {}

const projects = View.from(Workspaces, "project");

const issues = View.from(Workspaces, "issue");

const comments = View.from(Workspaces, "comment");

/** Demo B's five views (src/workspace-views.ts), unchanged. */
export const pageViews = {
  projects,
  visibleIssues: issues.join(projects, {
    as: "project",
    on: (issue, project) => issue.projectId.eq(project.id),
  }),
  commentsOn: comments,
  issueCountByProject: issues
    .groupBy((issue) => ({ projectId: issue.projectId }))
    .aggregate(() => ({ count: View.count() })),
  statusCounts: issues
    .groupBy((issue) => ({ projectId: issue.projectId, status: issue.status }))
    .aggregate(() => ({ count: View.count() })),
};

/** Demo B's workspaceViews: the five views in one View.live. The spike uses it as the oracle. */
export const workspaceViews = View.live({
  id: "issue-tracker-page",
  params: Workspaces.paramCodecs,
  views: pageViews,
});

/** One board: a project's issues joined to the project, and its status counts. A parameterized view. */
export const boardViews = (p: { readonly projectId: TypedExpression<string> }) => ({
  board: issues
    .where((issue) => issue.projectId.eq(p.projectId))
    .join(projects, { as: "project", on: (issue, project) => issue.projectId.eq(project.id) }),
  counts: issues
    .where((issue) => issue.projectId.eq(p.projectId))
    .groupBy((issue) => ({ status: issue.status }))
    .aggregate(() => ({ count: View.count() })),
});
