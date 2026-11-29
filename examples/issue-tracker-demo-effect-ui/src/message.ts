import { UiSchema } from "@effect/ui";
import { Schema } from "effect";
import { Intent, Stamp } from "./domain/intent.ts";
import { StatusFilter } from "./domain/workspace.ts";
import { Counts } from "./workspace-views.ts";

export const Message = UiSchema.TaggedEnum({
  ObservedWorkspace: { counts: Schema.optionalKey(Counts) },
  FailedReadWorkspace: { error: Schema.String },

  // Projects
  SelectedProject: { projectId: Schema.String },
  UpdatedProjectName: { value: Schema.String },
  UpdatedProjectDescription: { value: Schema.String },
  SubmittedProject: {},

  // Issues
  UpdatedIssueTitle: { value: Schema.String },
  SubmittedIssue: {},
  SelectedFilter: { filter: StatusFilter },
  SelectedIssueStatus: { issueId: Schema.String, value: Schema.String },
  ClickedIssueTitle: { issueId: Schema.String },
  UpdatedTitleDraft: { value: Schema.String },
  BlurredTitleDraft: {},
  PressedTitleDraftKey: { key: Schema.Literals(["Enter", "Escape"]) },

  // Comments
  UpdatedCommentDraft: { issueId: Schema.String, value: Schema.String },
  SubmittedComment: { issueId: Schema.String },

  // Optimistic writes and refusal notices.
  CompletedGenerateStamp: { intent: Intent, stamp: Stamp },
  FailedWrite: { error: Schema.String },
  CompletedWaitBeforeNoticeDismissal: { noticeId: Schema.Int },

  // Display name
  UpdatedDisplayName: { value: Schema.String },

  // Share controls
  ClickedCopyLink: {},
  SucceededCopyLink: {},
  FailedCopyLink: { error: Schema.String },
  CompletedWaitBeforeCopiedReset: {},
  ClickedNewWorkspace: {},
  SucceededCreateWorkspace: { workspaceId: Schema.String },
  FailedCreateWorkspace: { error: Schema.String },
});

export type Message = typeof Message.Type;
