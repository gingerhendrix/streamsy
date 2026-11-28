import type { View } from "@effect/ui";
import type { Html } from "@effect/ui/html";
import { Array } from "effect";
import { mainWorkspaceId } from "../domain/links.ts";
import { workspaceView } from "../domain/workspace.ts";
import { Message } from "../message.ts";
import { Sync, type Model, type Notice } from "../model.ts";
import { IssuesPanel } from "./issues.ts";
import { ProjectsPanel } from "./projects.ts";

// The markup and class names are the base app's React components, so the base
// app's stylesheet styles this page unchanged.

type H = Html.H<Message>;

export const PageView = (h: H, model: Model, workspaceId: string) =>
  Sync.match(model.sync, {
    Loading: () => Waiting(h, model, workspaceId, "Loading durable stream database…"),
    Failed: ({ error }) => Waiting(h, model, workspaceId, error),
    Live: () => Tracker(h, model, workspaceId),
  });

const Waiting = (h: H, model: Model, workspaceId: string, text: string) =>
  h.main
    .class("shell")
    .children(Topbar(h, model, workspaceId, []), h.div.class("loading").children(text));

const Tracker = (h: H, model: Model, workspaceId: string) => {
  const workspace = workspaceView(model.rows, model.pending);

  return h.main
    .class("shell")
    .children(
      Topbar(h, model, workspaceId, [
        ConnectionBadge(h, model.isOnline),
        NameField(h, model.displayName),
      ]),
      h.section
        .class("layout")
        .children(ProjectsPanel(h, model, workspace), IssuesPanel(h, model, workspace)),
      Notices(h, model.notices),
    );
};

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
