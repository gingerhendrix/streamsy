import { Array, Option, Record } from "effect";
import { describe, expect, test } from "vitest";
import { projectsOldestFirst, selectedProject } from "../../src/domain/workspace.ts";
import {
  applyChanges,
  commentsOn,
  emptyRows,
  issuesIn,
  statusCounts,
  visibleIssues,
  workspaceView,
} from "../selectors.ts";
import { comment, issue, project, upsertComment, upsertIssue, upsertProject } from "../support.ts";

const rows = applyChanges(emptyRows, [
  upsertProject(project),
  upsertIssue(issue("issue_a", { status: "in_progress", updatedAt: "2026-10-25T10:01:00.000Z" })),
  upsertIssue(issue("issue_b", { updatedAt: "2026-10-25T10:03:00.000Z" })),
  upsertIssue(issue("issue_c", { status: "done", updatedAt: "2026-10-25T10:02:00.000Z" })),
]);

const titles = (shown: ReadonlyArray<{ readonly title: string }>) =>
  Array.map(shown, ({ title }) => title);

describe("applyChanges", () => {
  test("upserts rows by key, and a later upsert replaces the row", () => {
    const next = applyChanges(rows, [upsertIssue(issue("issue_a", { title: "Renamed" }))]);

    expect(next.issues["issue_a"]?.title).toBe("Renamed");
    expect(Record.keys(next.issues)).toHaveLength(3);
  });

  test("a delete removes the row", () => {
    const next = applyChanges(rows, [
      { type: "issue", key: "issue_b", headers: { operation: "delete" } },
    ]);

    expect(next.issues["issue_b"]).toBeUndefined();
  });
});

describe("derived lists (A2)", () => {
  const inProject = issuesIn(workspaceView(rows), project.id);

  test("statusCounts counts each status and all issues", () => {
    expect(statusCounts(inProject)).toEqual({ all: 3, open: 1, in_progress: 1, done: 1 });
  });

  test("visibleIssues filters by status and sorts by last update, newest first", () => {
    expect(titles(visibleIssues(inProject, "all"))).toEqual([
      "Issue issue_b",
      "Issue issue_c",
      "Issue issue_a",
    ]);
    expect(titles(visibleIssues(inProject, "done"))).toEqual(["Issue issue_c"]);
  });

  test("commentsOn returns one issue's comments, oldest first", () => {
    const withComments = applyChanges(rows, [
      upsertComment(comment("comment_late", "issue_a", "2026-10-25T10:05:00.000Z")),
      upsertComment(comment("comment_early", "issue_a", "2026-10-25T10:04:00.000Z")),
      upsertComment(comment("comment_other", "issue_b", "2026-10-25T10:00:00.000Z")),
    ]);

    const ids = Array.map(commentsOn(workspaceView(withComments), "issue_a"), ({ id }) => id);

    expect(ids).toEqual(["comment_early", "comment_late"]);
  });
});

describe("project selection", () => {
  const earlier = { ...project, id: "early", createdAt: "2025-01-01T00:00:00.000Z" };
  const projects = projectsOldestFirst([project, earlier]);

  test("keeps the selected project or falls back to the oldest", () => {
    expect(selectedProject(projects, Option.some(project.id))).toEqual(Option.some(project));
    expect(selectedProject(projects, Option.some("removed"))).toEqual(Option.some(earlier));
  });
});
