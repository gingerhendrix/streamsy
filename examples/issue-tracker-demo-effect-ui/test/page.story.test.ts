import { Component } from "@effect/ui";
import { HtmlCommand } from "@effect/ui/html";
import { Story } from "@effect/ui/testing";
import { describe, it } from "@effect/vitest";
import { Effect, Option, Record } from "effect";
import { expect } from "vitest";
import {
  GenerateStamp,
  SaveDisplayName,
  SendWrite,
  WaitBeforeNoticeDismissal,
} from "../src/command.ts";
import { Intent } from "../src/domain/intent.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps } from "../src/page.ts";
import {
  connectionKey,
  issue,
  project,
  props,
  receivedViews,
  stamp,
  upsertIssue,
  upsertProject,
  workspaceKey,
  writeOffset,
} from "./support.ts";

// Stories drive `update` with messages and resolve the Commands it runs.
// Nothing runs: Subscriptions deliver by key and Commands stay pending.

const seeded = [upsertProject(project), upsertIssue(issue("issue_a"))];

/** A page that has read the seeded workspace. */
const live = Effect.map(Story.make(IssueTrackerPageNoDeps, props), (s) =>
  s.subscription(workspaceKey(), receivedViews(seeded)),
);

describe("the workspace stream", () => {
  it.effect("the page stays loading until the circuit catches up", () =>
    Effect.gen(function* () {
      const s = yield* Story.make(IssueTrackerPageNoDeps, { ...props, initialDisplayName: "" });
      expect(s.subscriptions).toEqual([workspaceKey(), connectionKey]);

      s.subscription(workspaceKey(), receivedViews(seeded, false));
      expect(s.model.sync._tag).toBe("Loading");
      expect(Record.keys(s.model.rows.issues)).toEqual(["issue_a"]);

      s.subscription(workspaceKey(), receivedViews(seeded));
      expect(s.model.sync._tag).toBe("Live");
    }),
  );

  it.effect("a new workspace opens a new reader", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.props({ ...props, workspaceId: "team-1" });
      expect(s.subscriptions).toEqual([workspaceKey("team-1"), connectionKey]);
    }),
  );

  it.effect("a failed read shows its error", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.subscription(
        workspaceKey(),
        Message.FailedReadWorkspace({ error: "Unable to open the workspace stream" }),
      );
      expect(s.model.sync).toEqual({
        _tag: "Failed",
        error: "Unable to open the workspace stream",
      });
    }),
  );

  it.effect("the connection Subscription sets the Offline flag", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.subscription(connectionKey, Message.ChangedConnection({ isOnline: false }));
      expect(s.model.isOnline).toBe(false);
    }),
  );
});

describe("optimistic writes (A4)", () => {
  it.effect("a new issue is pending until its offset commits", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const intent = Intent.CreateIssue({ projectId: project.id, title: "Write tests" });

      s.send(Message.UpdatedIssueTitle({ value: "  Write tests  " })).send(
        Message.SubmittedIssue(),
      );
      expect(s.model.issueTitle).toBe("");

      s.expectExact(GenerateStamp.make({ intent })).resolve(
        GenerateStamp,
        Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-1") }),
      );
      expect(s.model.pending).toHaveLength(1);
      expect(s.model.pending[0]?.write).toMatchObject({
        issue: { title: "Write tests", updatedBy: "Ada" },
      });

      s.expectHas(SendWrite).resolve(
        SendWrite,
        Message.SucceededSendWrite({ txid: "tx-1", awaitOffset: writeOffset }),
      );
      // The server accepted the write, but the stream has not shown it yet.
      expect(s.model.pending).toHaveLength(1);

      s.subscription(
        workspaceKey(),
        receivedViews(
          [upsertIssue(issue("issue_abcdef12", { title: "Write tests" }))],
          true,
          s.model.rows,
          writeOffset,
        ),
      );
      expect(s.model.pending).toHaveLength(0);
      expect(s.model.rows.issues["issue_abcdef12"]?.title).toBe("Write tests");
    }),
  );

  it.effect("a refused write rolls back and shows the server's message for a while", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const intent = Intent.UpdateIssue({ issueId: "issue_a", patch: { status: "in_progress" } });

      s.send(Message.SelectedIssueStatus({ issueId: "issue_a", value: "in_progress" })).resolve(
        GenerateStamp,
        Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-2") }),
      );
      expect(s.model.pending).toHaveLength(1);

      s.resolve(
        SendWrite,
        Message.FailedSendWrite({
          txid: "tx-2",
          error: "This project already has 3 issues in progress",
        }),
      );
      expect(s.model.pending).toHaveLength(0);
      expect(s.model.rows.issues["issue_a"]?.status).toBe("open");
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
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-3") }));
      expect(s.model.maybeSelectedProjectId).toEqual(Option.some("proj_abcdef12"));

      s.resolve(SendWrite, Message.SucceededSendWrite({ txid: "tx-3", awaitOffset: writeOffset }));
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
        .resolve(
          GenerateStamp,
          Message.CompletedGenerateStamp({ intent: rename, stamp: stamp("tx-4") }),
        )
        .resolve(SendWrite, Message.SucceededSendWrite({ txid: "tx-4", awaitOffset: writeOffset }))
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
