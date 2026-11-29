import { Component } from "@effect/ui";
import { HtmlCommand } from "@effect/ui/html";
import { Story } from "@effect/ui/testing";
import { Sync } from "@streamsy/sync";
import { AsyncResult } from "effect/reactivity";
import { describe, it } from "@effect/vitest";
import { Effect, Option } from "effect";
import { expect } from "vitest";
import { GenerateStamp, SaveDisplayName, WaitBeforeNoticeDismissal } from "../src/command.ts";
import { Intent } from "../src/domain/intent.ts";
import { CreateIssue, CreateProject, UpdateIssue, WriteRefused } from "../src/live-mutations.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps } from "../src/page.ts";
import {
  issue,
  project,
  props,
  status,
  workspaceResult,
  stamp,
  upsertIssue,
  upsertProject,
} from "./support.ts";

// A Story supplies each query result and resolves Commands without I/O.
const seeded = [upsertProject(project), upsertIssue(issue("issue_a"))];

const live = Effect.map(Story.make(IssueTrackerPageNoDeps, props), (s) =>
  s.loaded("workspace", workspaceResult(seeded)).loaded("status", status()),
);

describe("the workspace read", () => {
  it.effect("the page waits for its workspace query", () =>
    Effect.gen(function* () {
      const s = yield* Story.make(IssueTrackerPageNoDeps, props);
      expect(AsyncResult.isInitial(s.queries.workspace)).toBe(true);
      s.loaded("workspace", workspaceResult(seeded)).loaded("status", status());
      expect(s.model.confirmedCounts.issueCountByProject).toEqual({ [project.id]: 1 });
    }),
  );

  it.effect("a different workspace requests a new read", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.props({ ...props, workspaceId: "team-1" });
      // Effect UI keeps the last workspace while the new read loads.
      expect(s.queries.workspace.waiting).toBe(true);
      s.loaded("workspace", workspaceResult([]));
      expect(s.model.confirmedCounts.issueCountByProject).toEqual({});
    }),
  );

  it.effect("a terminal read error stays in the query", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.loadFailed(
        "workspace",
        new Sync.Failure({ reason: "Unable to open the workspace stream" }),
      );
      expect(AsyncResult.isFailure(s.queries.workspace)).toBe(true);
    }),
  );

  it.effect("the status query reports offline separately from the workspace", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.loaded("status", status(false));
      expect(s.queries.status).toMatchObject({ value: { online: false } });
      expect(AsyncResult.isSuccess(s.queries.workspace)).toBe(true);
    }),
  );
});

describe("optimistic writes (A4)", () => {
  it.effect("a new issue issues a Live mutation with its writer and selected project", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const intent = Intent.CreateIssue({ projectId: project.id, title: "Write tests" });
      s.send(Message.UpdatedIssueTitle({ value: "  Write tests  " })).send(
        Message.SubmittedIssue(),
      );
      expect(s.model.issueTitle).toBe("");

      s.expectExact(GenerateStamp.make({ intent })).resolve(
        GenerateStamp,
        Message.CompletedGenerateStamp({ intent, stamp: stamp() }),
      );
      s.expectHas(CreateIssue);
      expect(s.pending[0]?.command.args).toMatchObject({
        workspaceId: props.workspaceId,
        issue: {
          projectId: project.id,
          id: "issue_abcdef12",
          title: "Write tests",
          updatedBy: "Ada",
        },
      });
      s.resolve(CreateIssue, undefined);
    }),
  );

  it.effect("a refused write shows the server's message for a while", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const intent = Intent.UpdateIssue({ issueId: "issue_a", patch: { status: "in_progress" } });

      s.send(Message.SelectedIssueStatus({ issueId: "issue_a", value: "in_progress" })).resolve(
        GenerateStamp,
        Message.CompletedGenerateStamp({ intent, stamp: stamp() }),
      );

      s.fail(
        UpdateIssue,
        new WriteRefused({ message: "This project already has 3 issues in progress" }),
      );
      expect(s.model.notices).toEqual([
        { id: 0, message: "This project already has 3 issues in progress" },
      ]);

      s.expectExact(WaitBeforeNoticeDismissal.make({ noticeId: 0 })).resolve(
        WaitBeforeNoticeDismissal,
        Message.CompletedWaitBeforeNoticeDismissal({ noticeId: 0 }),
      );
      expect(s.model.notices).toEqual([]);
    }),
  );

  it.effect("a new project is selected at once", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const intent = Intent.CreateProject({ name: "New", description: "" });

      s.send(Message.UpdatedProjectName({ value: "New" }))
        .send(Message.SubmittedProject())
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp() }));
      expect(s.model.maybeSelectedProjectId).toEqual(Option.some("proj_abcdef12"));

      s.resolve(CreateProject, undefined);
    }),
  );

  it.effect("empty input and unknown statuses send nothing", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.send(Message.UpdatedIssueTitle({ value: "   " }))
        .send(Message.SubmittedIssue())
        .send(Message.SubmittedProject())
        .send(Message.SubmittedComment({ issueId: "issue_a" }))
        .send(Message.SelectedIssueStatus({ issueId: "issue_a", value: "blocked" }))
        .expectNone();
    }),
  );
});

describe("renaming an issue", () => {
  const rename = Intent.UpdateIssue({ issueId: "issue_a", patch: { title: "Renamed" } });

  it.effect("Enter saves once; the blur that follows saves nothing", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.send(Message.ClickedIssueTitle({ issueId: "issue_a" }))
        .expectExact(HtmlCommand.Focus)
        .resolve(HtmlCommand.Focus, { found: true })
        .send(Message.UpdatedTitleDraft({ value: "Renamed" }))
        .send(Message.PressedTitleDraftKey({ key: "Enter" }));
      expect(s.model.maybeTitleEdit).toEqual(Option.none());

      s.expectExact(GenerateStamp.make({ intent: rename }))
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent: rename, stamp: stamp() }))
        .resolve(UpdateIssue, undefined)
        // Closing the field removes it, and the browser sends one more blur.
        .send(Message.BlurredTitleDraft())
        .expectNone();
    }),
  );

  it.effect("an unchanged title sends nothing", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.send(Message.ClickedIssueTitle({ issueId: "issue_a" }))
        .resolve(HtmlCommand.Focus, { found: true })
        .send(Message.PressedTitleDraftKey({ key: "Enter" }))
        .send(Message.BlurredTitleDraft())
        .expectNone();
    }),
  );

  it.effect("Escape closes the field and keeps the title", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.send(Message.ClickedIssueTitle({ issueId: "issue_a" }))
        .resolve(HtmlCommand.Focus, { found: true })
        .send(Message.UpdatedTitleDraft({ value: "Renamed" }))
        .send(Message.PressedTitleDraftKey({ key: "Escape" }))
        .send(Message.BlurredTitleDraft())
        .expectNone();
      expect(s.model.maybeTitleEdit).toEqual(Option.none());
    }),
  );
});

describe("display name", () => {
  it.effect("the saved name seeds the Model; a new name is kept and saved", () =>
    Effect.gen(function* () {
      const s = yield* live;
      expect(s.model.displayName).toBe("Ada");

      s.send(Message.UpdatedDisplayName({ value: "Grace" }));
      expect(s.model.displayName).toBe("Grace");

      s.expectExact(SaveDisplayName.make({ name: "Grace" })).resolve(
        SaveDisplayName,
        Component.noop,
      );
    }),
  );
});
