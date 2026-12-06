import { Command, Component, Head } from "effect/ui";
import { Html } from "effect/ui/html";
import { anonymousAuthor, IssueStatus } from "@streamsy/issue-tracker-demo-contract/state-schema";
import { Sync } from "@streamsy/sync";
import { Live } from "@streamsy/sync/effect-ui";
import { Array, Layer, Option, Record, Schema } from "effect";
import { AsyncResult } from "effect/reactivity";
import {
  CopyLink,
  CreateWorkspace,
  focusTitleDraft,
  GenerateStamp,
  NavigateToWorkspace,
  SaveDisplayName,
  WaitBeforeCopiedReset,
  WaitBeforeNoticeDismissal,
} from "./command.ts";
import { idFor, Intent } from "./domain/intent.ts";
import { projectsOldestFirst, selectedProject } from "./domain/workspace.ts";
import {
  CreateComment,
  CreateIssue,
  CreateProject,
  UpdateIssue,
  type WriteRefused,
} from "./live-mutations.ts";
import { Message } from "./message.ts";
import { Model, Props } from "./model.ts";
import { layerBrowser } from "./services.ts";
import {
  countsOf,
  emptyCounts,
  Workspace,
  workspaceStreams,
  type WorkspaceResult,
} from "./workspace-views.ts";
import { PageView } from "./view/view.ts";

const IssueTrackerPageDef = Html.component({
  name: "IssueTrackerPage",
  props: Props,
  model: Model,
  message: Message,
  queries: {
    workspace: {
      query: Workspace,
      args: ({ props }) => ({ workspaceId: props.workspaceId }),
      onChange: (result) =>
        Message.ObservedWorkspace(
          AsyncResult.isSuccess(result) && !result.value.pending
            ? { counts: countsOf(result.value.rows) }
            : {},
        ),
    },
    status: { query: Live.Status, args: () => ({}) },
  },
});

/** The name to write with, when the user gave one. */
const writerOf = (model: Model) =>
  Option.liftPredicate(model.displayName.trim(), (name) => name !== "");

type WorkspaceRead = AsyncResult.AsyncResult<WorkspaceResult, Sync.EntryError | Sync.ResultError>;

const currentProject = (model: Model, workspace: WorkspaceRead) =>
  AsyncResult.isSuccess(workspace)
    ? selectedProject(
        projectsOldestFirst(workspace.value.rows.projects),
        model.maybeSelectedProjectId,
      )
    : Option.none();

const findIssue = (workspace: WorkspaceRead, issueId: string) =>
  AsyncResult.isSuccess(workspace)
    ? Array.findFirst(workspace.value.rows.visibleIssues, ({ id }) => id === issueId)
    : Option.none();

const writeResult = {
  onSuccess: () => Component.noop,
  // A refusal carries the server's reason. Each sync error class has a message.
  onFailure: (error: WriteRefused | Sync.MutateError) =>
    Message.FailedWrite({ error: error.message }),
};

/** Stamp an intent. Its pending row appears when the stamp comes back. */
const stamp = (intent: Intent) => GenerateStamp.make({ intent });

/** Close the title field and rename the issue when the title changed. */
const saveTitle = IssueTrackerPageDef.update(($) =>
  Option.match($.model.maybeTitleEdit, {
    onNone: () => $.model,
    onSome: ({ issueId, draft }) => {
      const closed = $.evolve({ maybeTitleEdit: Option.none() });
      const title = draft.trim();

      const isRename = Option.match(findIssue($.queries.workspace, issueId), {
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
    confirmedCounts: emptyCounts,
    maybeReadError: Option.none(),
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
    ObservedWorkspace: ($, { counts }) =>
      counts === undefined ? $.model : $.evolve({ confirmedCounts: counts }),

    FailedReadWorkspace: ($, { error }) => $.evolve({ maybeReadError: Option.some(error) }),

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

      return Option.match(currentProject($.model, $.queries.workspace), {
        onNone: () => $.model,
        onSome: ({ id }) =>
          title === ""
            ? $.model
            : $.evolve({ issueTitle: "" }).run(stamp(Intent.CreateIssue({ projectId: id, title }))),
      });
    },

    SelectedFilter: ($, { filter }) => $.evolve({ filter }),

    // The select offers only the three statuses; anything else is not a change.
    SelectedIssueStatus: ($, { issueId, value }) =>
      Schema.is(IssueStatus)(value)
        ? $.run(stamp(Intent.UpdateIssue({ issueId, patch: { status: value } })))
        : $.model,

    ClickedIssueTitle: ($, { issueId }) =>
      Option.match(findIssue($.queries.workspace, issueId), {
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
      const { workspaceId } = $.props;
      const { at } = generated;
      const updatedBy = Option.getOrUndefined(writerOf($.model));

      return Intent.match(intent, {
        CreateProject: ({ name, description }) => {
          const id = idFor("proj", generated);
          const project = { id, name, description, createdAt: at };

          return $.evolve({ maybeSelectedProjectId: Option.some(id) }).run(
            Command.match(CreateProject.make({ workspaceId, project }), writeResult),
          );
        },
        CreateIssue: ({ projectId, title }) => {
          const issue = {
            id: idFor("issue", generated),
            projectId,
            title,
            status: "open" as const,
            createdAt: at,
            updatedAt: at,
            ...(updatedBy === undefined ? undefined : { updatedBy }),
          };

          return $.run(Command.match(CreateIssue.make({ workspaceId, issue }), writeResult));
        },
        UpdateIssue: ({ issueId, patch }) =>
          $.run(
            Command.match(
              UpdateIssue.make({
                workspaceId,
                issueId,
                patch,
                updatedAt: at,
                ...(updatedBy === undefined ? undefined : { updatedBy }),
              }),
              writeResult,
            ),
          ),
        CreateComment: ({ issueId, body }) => {
          const comment = {
            id: idFor("comment", generated),
            issueId,
            body,
            author: updatedBy ?? anonymousAuthor,
            createdAt: at,
          };

          return $.run(Command.match(CreateComment.make({ workspaceId, comment }), writeResult));
        },
      });
    },

    FailedWrite: ($, { error }) => {
      const noticeId = $.model.nextNoticeId;

      return $.evolve({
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

  head: () => [Head.title("Streamsy Issue Tracker Demo (Effect UI + Views)")],

  view: (h, model) => PageView(h, model, h.props.workspaceId, h.queries),
});

/** The page owns the engine, queries and Commands. Platform services come from the entry. */
export const pageLayer = Layer.mergeAll(
  GenerateStamp.layer,
  CreateProject.layer,
  CreateIssue.layer,
  UpdateIssue.layer,
  CreateComment.layer,
  SaveDisplayName.layer,
  CopyLink.layer,
  CreateWorkspace.layer,
  NavigateToWorkspace.layer,
).pipe(Layer.provideMerge(Live.layer({ streams: workspaceStreams, queries: [Workspace] })));

/**
 * The page the entry mounts. It owns the workspace reader for its lifetime,
 * so it provides the reader as well as its Commands.
 */
export const IssueTrackerPage = Component.provide(
  IssueTrackerPageNoDeps,
  pageLayer.pipe(Layer.provide(layerBrowser)),
  {
    // `RemoteStreams` can fail to build. The page shows it as a failed read.
    onFailure: () => Message.FailedReadWorkspace({ error: "Unable to open the workspace stream" }),
  },
);
