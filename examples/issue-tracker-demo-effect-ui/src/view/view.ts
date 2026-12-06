import type { View } from "effect/ui";
import type { Html } from "effect/ui/html";
import { StreamNotFound } from "@streamsy/core";
import { Sync, SyncStreamFault } from "@streamsy/sync";
import { Array, Option, Schema } from "effect";
import { AsyncResult } from "effect/reactivity";
import { mainWorkspaceId } from "../domain/links.ts";
import { Message } from "../message.ts";
import type { Model, Notice } from "../model.ts";
import type { WorkspaceResult } from "../workspace-views.ts";
import { IssuesPanel } from "./issues.ts";
import { ProjectsPanel } from "./projects.ts";

// The markup and class names are the base app's React components, so the base
// app's stylesheet styles this page unchanged.

type H = Html.H<Message>;

interface Reads {
  readonly workspace: AsyncResult.AsyncResult<WorkspaceResult, Sync.EntryError | Sync.ResultError>;
  readonly status: AsyncResult.AsyncResult<Sync.Status>;
}

// A follower that ended carries the core error that ended it as `reason`.
const readError = (failure: Sync.EntryError | Sync.ResultError) =>
  Schema.is(SyncStreamFault)(failure) && Schema.is(StreamNotFound)(failure.reason)
    ? `Input stream ${failure.reason.id} is missing`
    : failure.message;

export const PageView = (h: H, model: Model, workspaceId: string, reads: Reads) => {
  if (Option.isSome(model.maybeReadError))
    return Waiting(h, model, workspaceId, model.maybeReadError.value);

  return AsyncResult.matchWithError(reads.workspace, {
    onInitial: () => Waiting(h, model, workspaceId, "Loading durable stream database…"),
    onError: (failure) => Waiting(h, model, workspaceId, readError(failure)),
    onDefect: () => Waiting(h, model, workspaceId, "Unable to open the workspace stream"),
    onSuccess: ({ value }) =>
      Tracker(
        h,
        model,
        workspaceId,
        value,
        AsyncResult.isSuccess(reads.status) ? reads.status.value.online : true,
      ),
  });
};

const Waiting = (h: H, model: Model, workspaceId: string, text: string) =>
  h.main
    .class("shell")
    .children(Topbar(h, model, workspaceId, []), h.div.class("loading").children(text));

const Tracker = (
  h: H,
  model: Model,
  workspaceId: string,
  workspace: WorkspaceResult,
  isOnline: boolean,
) =>
  h.main
    .class("shell")
    .children(
      Topbar(h, model, workspaceId, [
        ConnectionBadge(h, isOnline),
        NameField(h, model.displayName),
      ]),
      h.section
        .class("layout")
        .children(
          ProjectsPanel(h, model, workspace.rows.projects),
          IssuesPanel(h, model, workspace),
        ),
      Notices(h, model.notices),
    );

/** The page header. `tools` sit between the brand and the share controls. */
const Topbar = <C extends View.Children<Message>>(
  h: H,
  model: Model,
  workspaceId: string,
  tools: C,
) =>
  h.header
    .class("topbar")
    .children(
      h.div
        .class("brand")
        .children(
          h.span.class("brand-mark").attr("aria-hidden", "true").children("S"),
          h.span.class("brand-name").children("Streamsy"),
          h.span.class("brand-divider").children("/"),
          h.span.class("brand-app").children("Issue Tracker"),
        ),
      h.div.class("topbar-tools").children(tools, ShareControls(h, model, workspaceId)),
    );

/** Shows "Offline" while the stream reader cannot reach the server. */
const ConnectionBadge = (h: H, isOnline: boolean) =>
  !isOnline &&
  h.span
    .class("offline-badge")
    .attr("title", "Reconnecting to the workspace stream")
    .children("Offline");

/** The display name that this browser writes with. */
const NameField = (h: H, displayName: string) =>
  h.label.class("name-field").children(
    h.span("Name"),
    h.input
      .attrs({ placeholder: "anonymous", "aria-label": "Your display name", maxlength: "40" })
      .value(displayName)
      .on("input", ({ value }) => Message.UpdatedDisplayName({ value })),
  );

/**
 * Create a fresh shared workspace and copy the current URL. Anyone who opens
 * the copied link syncs to the same workspace stream live.
 */
const ShareControls = (h: H, model: Model, workspaceId: string) =>
  h.div.class("share-controls").children(
    workspaceId !== mainWorkspaceId &&
      h.span.class("share-workspace").attr("title", "Shared workspace id").children(workspaceId),
    workspaceId !== mainWorkspaceId &&
      h.a.class("share-back").attr("href", "?").children("Demo workspace"),
    h.button
      .attr("type", "button")
      .class("subtle")
      .on("click", Message.ClickedCopyLink())
      .children(model.isLinkCopied ? "Copied" : "Copy link"),
    h.button
      .attr("type", "button")
      .disabled(model.isCreatingWorkspace)
      .on("click", Message.ClickedNewWorkspace())
      .children(model.isCreatingWorkspace ? "Creating…" : "New shared workspace"),
  );

const Notices = (h: H, notices: ReadonlyArray<Notice>) =>
  h.div
    .attrs({ class: "notices", role: "status", "aria-live": "polite" })
    .children(
      ...Array.map(notices, (notice) =>
        h.p
          .key(String(notice.id))
          .class("notice")
          .children(h.span.class("notice-label").children("Change rejected"), notice.message),
      ),
    );
