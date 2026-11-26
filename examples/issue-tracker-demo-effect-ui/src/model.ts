import { UiSchema } from "@effect/ui";
import { Offset } from "@streamsy/core";
import { Schema } from "effect";
import { PendingWrite, Rows, StatusFilter } from "./domain/workspace.ts";
import { Counts } from "./workspace-views.ts";

/** How far the page has read the workspace stream. */
export const Sync = UiSchema.TaggedEnum({
  Loading: {},
  Live: {},
  Failed: { error: Schema.String },
});

export type Sync = typeof Sync.Type;

/** The title field of one issue, while the user renames it. */
export const TitleEdit = Schema.Struct({ issueId: Schema.String, draft: Schema.String });

export type TitleEdit = typeof TitleEdit.Type;

/** A short message about a change that the server refused. */
export const Notice = Schema.Struct({ id: Schema.Int, message: Schema.String });

export type Notice = typeof Notice.Type;

/**
 * The page's props. The workspace is read from `?w=` once per page load. The
 * display name is a seed: the Model owns it after `init`.
 */
export const Props = Schema.Struct({
  workspaceId: Schema.String,
  initialDisplayName: Schema.String,
});

export type Props = typeof Props.Type;

/**
 * The workspace comes from props. The rest is the Foldkit page's Model.
 *
 * `rows`, `counts` and `offset` are the latest committed `View.live`
 * snapshot. They are pushed by a Subscription, not fetched by a Query, and
 * `update` needs `offset` to confirm pending writes, so the Model keeps them.
 */
export const Model = Schema.Struct({
  /** The name this browser writes with. Empty means anonymous. */
  displayName: Schema.String,
  sync: Sync,
  /** Whether the last stream read reached the server. */
  isOnline: Schema.Boolean,
  /** The committed outputs of the page circuit. */
  rows: Rows,
  counts: Counts,
  offset: Offset,
  /** Local changes that wait until the view reaches their append offset. */
  pending: Schema.Array(PendingWrite),
  maybeSelectedProjectId: Schema.Option(Schema.String),
  filter: StatusFilter,
  projectName: Schema.String,
  projectDescription: Schema.String,
  issueTitle: Schema.String,
  /** The comment field of each issue, by issue id. */
  commentDrafts: Schema.Record(Schema.String, Schema.String),
  maybeTitleEdit: Schema.Option(TitleEdit),
  notices: Schema.Array(Notice),
  nextNoticeId: Schema.Int,
  isCreatingWorkspace: Schema.Boolean,
  isLinkCopied: Schema.Boolean,
});

export type Model = typeof Model.Type;
