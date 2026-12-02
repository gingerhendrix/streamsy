import type { Html } from "effect/ui/html";
import {
  issueStatuses,
  wipLimit,
  type IssueStatus,
} from "@streamsy/issue-tracker-demo-contract/state-schema";
import type { Comment, Issue, Project } from "@streamsy/issue-tracker-demo-contract/types";
import { STATUS_LABEL, formatRelativeTime, shortId } from "issue-tracker-demo/src/utils/format.ts";
import { Array, Option, Order, Record } from "effect";
import { TitleDraft } from "../command.ts";
import { projectsOldestFirst, selectedProject, type StatusFilter } from "../domain/workspace.ts";
import { Message } from "../message.ts";
import type { Model, TitleEdit } from "../model.ts";
import type { WorkspaceResult } from "../workspace-views.ts";

type H = Html.H<Message>;

const filters: ReadonlyArray<{ readonly value: StatusFilter; readonly label: string }> = [
  { value: "all", label: "All" },
  { value: "open", label: "Open" },
  { value: "in_progress", label: "In progress" },
  { value: "done", label: "Done" },
];

const statusOptions: Record<IssueStatus, string> = {
  open: "Open",
  in_progress: "In progress",
  done: "Done",
};

export const IssuesPanel = (h: H, model: Model, workspace: WorkspaceResult) =>
  Option.match(
    selectedProject(projectsOldestFirst(workspace.rows.projects), model.maybeSelectedProjectId),
    {
      onNone: () =>
        h.section
          .class("panel issues")
          .children(
            Toolbar(h, "No project selected", "0 issues"),
            h.div
              .class("issue-list")
              .children(
                h.div.class("empty-state").children("Create a project to start tracking issues."),
              ),
          ),
      onSome: (project) => ProjectIssues(h, model, workspace, project),
    },
  );

const latestIssueFirst = Order.flip(Order.mapInput(Order.String, (row: Issue) => row.updatedAt));

const oldestCommentFirst = Order.mapInput(Order.String, (row: Comment) => row.createdAt);

/** Select the current project and filter from the workspace-wide outputs. */
const ProjectIssues = (h: H, model: Model, workspace: WorkspaceResult, project: Project) => {
  const counts = {
    all: model.confirmedCounts.issueCountByProject[project.id] ?? 0,
    open: 0,
    in_progress: 0,
    done: 0,
  };

  for (const group of model.confirmedCounts.statusCounts) {
    if (group.projectId === project.id) counts[group.status] = group.count;
  }

  const count = counts[model.filter];

  const visible = Array.sort(
    Array.filter(
      workspace.rows.visibleIssues,
      (row) =>
        row.projectId === project.id && (model.filter === "all" || row.status === model.filter),
    ),
    latestIssueFirst,
  );

  const commentsByIssue = Array.groupBy(workspace.rows.comments, ({ issueId }) => issueId);

  return h.section.class("panel issues").children(
    Toolbar(
      h,
      project.name,
      `${count} ${count === 1 ? "issue" : "issues"} · ${shortId(project.id)}`,
    ),
    NewIssueForm(h, model.issueTitle),
    FilterRow(h, model.filter, counts),
    h.div.class("issue-list").children(
      ...Array.match(visible, {
        onEmpty: () => [EmptyIssues(h, model.filter)],
        onNonEmpty: (issues) =>
          Array.map(issues, (issue) =>
            IssueRow(
              h,
              model,
              issue,
              Array.sort(commentsByIssue[issue.id] ?? [], oldestCommentFirst),
              model.confirmedCounts.commentCountByIssue[issue.id] ?? 0,
              workspace.pending,
            ),
          ),
      }),
    ),
  );
};

const Toolbar = (h: H, title: string, summary: string) =>
  h.div
    .class("issues-toolbar")
    .children(h.div.class("issues-title").children(h.h2(title), h.p(summary)));

const NewIssueForm = (h: H, issueTitle: string) =>
  h.form
    .class("new-issue-form")
    .on("submit", Message.SubmittedIssue())
    .children(
      h.input
        .attrs({ placeholder: "Describe a new issue…", "aria-label": "New issue title" })
        .value(issueTitle)
        .on("input", ({ value }) => Message.UpdatedIssueTitle({ value })),
      h.button.attr("type", "submit").children("Add issue"),
    );

const FilterRow = (h: H, selected: StatusFilter, counts: Record<StatusFilter, number>) =>
  h.div
    .attrs({ class: "filter-row", role: "group", "aria-label": "Filter issues by status" })
    .children(
      ...Array.map(filters, ({ value, label }) =>
        h.button
          .key(value)
          .attrs({ type: "button", "aria-pressed": value === selected ? "true" : "false" })
          .class("filter-chip", value === selected && "selected")
          .on("click", Message.SelectedFilter({ filter: value }))
          .children(
            label,
            h.span
              .class("filter-count")
              .children(`${counts[value]}${value === "in_progress" ? `/${wipLimit}` : ""}`),
          ),
      ),
    );

const EmptyIssues = (h: H, filter: StatusFilter) =>
  h.div
    .class("empty-state")
    .children(
      filter === "all" ? "No issues in this project yet." : "No issues with this status.",
      h.span
        .class("hint")
        .children("Create one above — mutations append events to the durable stream."),
    );

/** A pending workspace result fades the issue rows until the write confirms. */
const IssueRow = (
  h: H,
  model: Model,
  issue: Issue,
  comments: ReadonlyArray<Comment>,
  commentCount: number,
  isPending: boolean,
) => {
  const maybeEdit = Option.filter(model.maybeTitleEdit, (edit) => edit.issueId === issue.id);

  return h.article
    .key(issue.id)
    .class("issue-row", isPending && "pending")
    .attr("aria-busy", isPending ? "true" : "false")
    .children(
      h.span.class(`status-pill status-${issue.status}`).children(STATUS_LABEL[issue.status]),
      h.div.class("issue-main").children(
        Option.match(maybeEdit, {
          onNone: () => TitleButton(h, issue),
          onSome: (edit) => TitleInput(h, issue, edit),
        }),
        h.div
          .class("issue-meta")
          .children(
            h.span.class("issue-id").children(`ISS-${shortId(issue.id)}`),
            h.span.class("issue-meta-divider").children("·"),
            h.span.children(
              `updated ${formatRelativeTime(issue.updatedAt)}${issue.updatedBy ? ` by ${issue.updatedBy}` : ""}`,
            ),
            h.span.class("issue-meta-divider").children("·"),
            h.span.children(`${commentCount} ${commentCount === 1 ? "comment" : "comments"}`),
          ),
      ),
      h.div.class("issue-actions").children(StatusSelect(h, issue)),
      Comments(h, model, issue, comments, isPending),
    );
};

/** The title, as a button that turns into a text field. */
const TitleButton = (h: H, issue: Issue) =>
  h.h3.class("issue-title").children(
    h.button
      .attrs({ type: "button", title: "Rename" })
      .class("issue-title-button")
      .on("click", Message.ClickedIssueTitle({ issueId: issue.id }))
      .children(issue.title),
  );

/** Enter or blur saves; Escape cancels. */
const TitleInput = (h: H, issue: Issue, edit: TitleEdit) =>
  h.input
    .ref(TitleDraft.at(issue.id))
    .class("issue-title-input")
    .attr("aria-label", `New title for ${issue.title}`)
    .value(edit.draft)
    .on("input", ({ value }) => Message.UpdatedTitleDraft({ value }))
    .on("blur", Message.BlurredTitleDraft())
    .on(
      "keydown",
      ({ key }) =>
        key === "Enter" || key === "Escape" ? Message.PressedTitleDraftKey({ key }) : undefined,
      { preventDefault: true },
    );

const StatusSelect = (h: H, issue: Issue) =>
  h.select
    .attr("aria-label", `Status for ${issue.title}`)
    .value(issue.status)
    .on("change", ({ value }) => Message.SelectedIssueStatus({ issueId: issue.id, value }))
    .children(
      ...Array.map(issueStatuses, (status) =>
        h.option
          .key(status)
          .attr("value", status)
          .selected(status === issue.status)
          .children(statusOptions[status]),
      ),
    );

const Comments = (
  h: H,
  model: Model,
  issue: Issue,
  comments: ReadonlyArray<Comment>,
  isPending: boolean,
) =>
  h.section.class("comments").children(
    ...Array.match(comments, {
      onEmpty: () => [h.p.class("comments-empty").children("No comments yet.")],
      onNonEmpty: (shown) =>
        Array.map(shown, (comment) =>
          h.p
            .key(comment.id)
            .class("comment", isPending && "pending")
            .children(h.span.class("author").children(comment.author), comment.body),
        ),
    }),
    h.form
      .class("comment-form")
      .on("submit", Message.SubmittedComment({ issueId: issue.id }))
      .children(
        h.input
          .attrs({ placeholder: "Add a comment", "aria-label": `Comment on ${issue.title}` })
          .value(Option.getOrElse(Record.get(model.commentDrafts, issue.id), () => ""))
          .on("input", ({ value }) => Message.UpdatedCommentDraft({ issueId: issue.id, value })),
        h.button.attr("type", "submit").class("subtle").children("Comment"),
      ),
  );
