import { Component, Head, Subscription } from "@effect/ui";
import { Html } from "@effect/ui/html";
import { compare, ZERO_OFFSET } from "@streamsy/core";
import { IssueStatus } from "@streamsy/issue-tracker-demo-contract/state-schema";
import { Array, Layer, Option, Record, Schema } from "effect";
import {
  CopyLink,
  CreateWorkspace,
  focusTitleDraft,
  GenerateStamp,
  NavigateToWorkspace,
  SaveDisplayName,
  SendWrite,
  WaitBeforeCopiedReset,
  WaitBeforeNoticeDismissal,
} from "./command.ts";
import { Intent, toPendingWrite } from "./domain/intent.ts";
import {
  emptyRows,
  projectsOldestFirst,
  selectedProject,
  workspaceView,
  Write,
} from "./domain/workspace.ts";
import { Message } from "./message.ts";
import { Model, Props, Sync } from "./model.ts";
import { layerBrowser } from "./services.ts";
import { connectionMessages, workspaceMessages } from "./subscription.ts";
import { PageView } from "./view/view.ts";

const IssueTrackerPageDef = Html.component({
  name: "IssueTrackerPage",
  props: Props,
  model: Model,
  message: Message,
});

/** The name to write with, when the user gave one. */
const writerOf = (model: Model) =>
  Option.liftPredicate(model.displayName.trim(), (name) => name !== "");

/** The project the issue list shows: the selection, or the first project. */
const currentProject = (model: Model) =>
  selectedProject(
    projectsOldestFirst(workspaceView(model.rows, model.pending)),
    model.maybeSelectedProjectId,
  );

/** The issues as the page shows them, by id. */
const workspaceIssues = (model: Model) =>
  Record.fromEntries(
    Array.map(workspaceView(model.rows, model.pending).issues, ({ row }) => [row.id, row] as const),
  );

/** Stamp an intent. Its pending row appears when the stamp comes back. */
const stamp = (intent: Intent) => GenerateStamp.make({ intent });

/** Close the title field and rename the issue when the title changed. */
const saveTitle = IssueTrackerPageDef.update(($) =>
  Option.match($.model.maybeTitleEdit, {
    onNone: () => $.model,
    onSome: ({ issueId, draft }) => {
      const closed = $.evolve({ maybeTitleEdit: Option.none() });
      const title = draft.trim();

      const isRename = Option.match(Record.get(workspaceIssues($.model), issueId), {
        onNone: () => false,
        onSome: (issue) => title !== "" && title !== issue.title,
      });

      return isRename
        ? closed.run(stamp(Intent.UpdateIssue({ issueId, patch: { title } })))
        : closed;
    },
  }),
);

/** The page as defined. It requires its Commands and the workspace reader. */
export const IssueTrackerPageNoDeps = IssueTrackerPageDef.make({
  init: ($) => ({
    displayName: $.props.initialDisplayName,
    sync: Sync.Loading(),
    isOnline: true,
    rows: emptyRows,
    counts: { issueCountByProject: {}, statusCounts: [] },
    pending: [],
    offset: ZERO_OFFSET,
    maybeSelectedProjectId: Option.none(),
    filter: "all",
    projectName: "",
    projectDescription: "",
    issueTitle: "",
    commentDrafts: {},
    maybeTitleEdit: Option.none(),
    notices: [],
    nextNoticeId: 0,
    isCreatingWorkspace: false,
    isLinkCopied: false,
  }),

  update: {
    ReceivedViews: ($, { rows, counts, offset, caughtUp }) =>
      $.evolve({
        rows,
        counts,
        offset,
        sync: (sync) => (caughtUp ? Sync.Live() : sync),
        pending: Array.filter(
          ({ awaitOffset }) => awaitOffset === undefined || compare(offset, awaitOffset) < 0,
        ),
      }),

    ChangedConnection: ($, { isOnline }) => $.evolve({ isOnline }),

    FailedReadWorkspace: ($, { error }) => $.evolve({ sync: Sync.Failed({ error }) }),

    SelectedProject: ($, { projectId }) =>
      $.evolve({ maybeSelectedProjectId: Option.some(projectId) }),

    UpdatedProjectName: ($, { value }) => $.evolve({ projectName: value }),

    UpdatedProjectDescription: ($, { value }) => $.evolve({ projectDescription: value }),

    SubmittedProject: ($) => {
      const name = $.model.projectName.trim();

      if (name === "") return $.model;

      return $.evolve({ projectName: "", projectDescription: "" }).run(
        stamp(Intent.CreateProject({ name, description: $.model.projectDescription.trim() })),
      );
    },

    UpdatedIssueTitle: ($, { value }) => $.evolve({ issueTitle: value }),

    SubmittedIssue: ($) => {
      const title = $.model.issueTitle.trim();

      return Option.match(currentProject($.model), {
        onNone: () => $.model,
        onSome: ({ row }) =>
          title === ""
            ? $.model
            : $.evolve({ issueTitle: "" }).run(
                stamp(Intent.CreateIssue({ projectId: row.id, title })),
              ),
      });
    },

    SelectedFilter: ($, { filter }) => $.evolve({ filter }),

    // The select offers only the three statuses; anything else is not a change.
    SelectedIssueStatus: ($, { issueId, value }) =>
      Schema.is(IssueStatus)(value)
        ? $.run(stamp(Intent.UpdateIssue({ issueId, patch: { status: value } })))
        : $.model,

    ClickedIssueTitle: ($, { issueId }) =>
      Option.match(Record.get(workspaceIssues($.model), issueId), {
        onNone: () => $.model,
        onSome: ({ title }) =>
          $.evolve({ maybeTitleEdit: Option.some({ issueId, draft: title }) }).run(
            focusTitleDraft(issueId),
          ),
      }),

    UpdatedTitleDraft: ($, { value }) =>
      $.evolve({ maybeTitleEdit: Option.map((edit) => ({ ...edit, draft: value })) }),

    // Closing the field removes it, and the browser can then send one more
    // blur. The edit is gone by then, so one edit saves at most once.
    BlurredTitleDraft: ($) => $.combine(saveTitle),

    // Enter saves. Escape closes the field and keeps the old title.
    PressedTitleDraftKey: ($, { key }) =>
      key === "Enter" ? $.combine(saveTitle) : $.evolve({ maybeTitleEdit: Option.none() }),

    UpdatedCommentDraft: ($, { issueId, value }) =>
      $.evolve({ commentDrafts: Record.set(issueId, value) }),

    SubmittedComment: ($, { issueId }) => {
      const body = Option.getOrElse(Record.get($.model.commentDrafts, issueId), () => "").trim();

      if (body === "") return $.model;

      return $.evolve({ commentDrafts: Record.remove(issueId) }).run(
        stamp(Intent.CreateComment({ issueId, body })),
      );
    },

    CompletedGenerateStamp: ($, { intent, stamp: generated }) => {
      const pending = toPendingWrite(intent, generated, writerOf($.model));

      // A new project is selected at once. If the server refuses it, the
      // selection falls back to the first project.
      const maybeNewProjectId = Write.guards.CreateProject(pending.write)
        ? Option.some(pending.write.project.id)
        : $.model.maybeSelectedProjectId;

      return $.evolve({
        pending: Array.append(pending),
        maybeSelectedProjectId: maybeNewProjectId,
      }).run(SendWrite.make({ workspaceId: $.props.workspaceId, pending }));
    },

    SucceededSendWrite: ($, { txid, awaitOffset }) =>
      $.evolve({
        pending:
          compare($.model.offset, awaitOffset) >= 0
            ? Array.filter((write) => write.txid !== txid)
            : Array.map((write) => (write.txid === txid ? { ...write, awaitOffset } : write)),
      }),

    FailedSendWrite: ($, { txid, error }) => {
      const noticeId = $.model.nextNoticeId;

      return $.evolve({
        pending: Array.filter((write) => write.txid !== txid),
        notices: Array.append({ id: noticeId, message: error }),
        nextNoticeId: (id) => id + 1,
      }).run(WaitBeforeNoticeDismissal.make({ noticeId }));
    },

    CompletedWaitBeforeNoticeDismissal: ($, { noticeId }) =>
      $.evolve({ notices: Array.filter((notice) => notice.id !== noticeId) }),

    UpdatedDisplayName: ($, { value }) =>
      $.evolve({ displayName: value }).run(SaveDisplayName.make({ name: value })),

    ClickedCopyLink: ($) => $.run(CopyLink.make({})),

    SucceededCopyLink: ($) => $.evolve({ isLinkCopied: true }).run(WaitBeforeCopiedReset.make({})),

    // The button keeps its label, so the user sees that nothing was copied.
    FailedCopyLink: ($) => $.model,

    CompletedWaitBeforeCopiedReset: ($) => $.evolve({ isLinkCopied: false }),

    ClickedNewWorkspace: ($) =>
      $.model.isCreatingWorkspace
        ? $.model
        : $.evolve({ isCreatingWorkspace: true }).run(CreateWorkspace.make({})),

    SucceededCreateWorkspace: ($, { workspaceId }) =>
      $.run(NavigateToWorkspace.make({ workspaceId })),

    FailedCreateWorkspace: ($) => $.evolve({ isCreatingWorkspace: false }),
  },

  // The workspace reader is keyed on the workspace, so a new workspace closes
  // the old reader before the new one starts.
  subscriptions: ({ props }) => [
    Subscription.make("workspace", props.workspaceId, workspaceMessages),
    Subscription.make("connection", connectionMessages),
  ],

  head: () => [Head.title("Streamsy Issue Tracker Demo (Effect UI + Views)")],

  view: (h, model) => PageView(h, model, h.props.workspaceId),
});

/** The Layers the page's Commands and Subscriptions capture. Platform services come from the entry. */
export const pageLayer = Layer.mergeAll(
  GenerateStamp.layer,
  SendWrite.layer,
  SaveDisplayName.layer,
  CopyLink.layer,
  CreateWorkspace.layer,
  NavigateToWorkspace.layer,
);

/**
 * The page the entry mounts. It owns the workspace reader for its lifetime,
 * so it provides the reader as well as its Commands.
 */
export const IssueTrackerPage = Component.provide(
  IssueTrackerPageNoDeps,
  Layer.merge(pageLayer, layerBrowser),
  {
    // `RemoteStreams` can fail to build. The page shows it as a failed read.
    onFailure: () => Message.FailedReadWorkspace({ error: "Unable to open the workspace stream" }),
  },
);
