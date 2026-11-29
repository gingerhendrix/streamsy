import { Schema } from "effect";
import { StatusFilter } from "./domain/workspace.ts";
import { Counts } from "./workspace-views.ts";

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

/** Local UI state. The workspace rows live in the query cache. */
export const Model = Schema.Struct({
  displayName: Schema.String,
  /** The counters stay at their last confirmed values while a write is pending. */
  confirmedCounts: Counts,
  maybeReadError: Schema.Option(Schema.String),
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
