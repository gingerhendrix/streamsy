import { HtmlLocator, HtmlScene } from "@effect/ui/html/testing";
import { Locator } from "@effect/ui/testing";
import { describe, it } from "@effect/vitest";
import { Effect } from "effect";
import { GenerateStamp, SendWrite, WaitBeforeNoticeDismissal } from "../src/command.ts";
import { Intent } from "../src/domain/intent.ts";
import { emptyRows } from "../src/domain/workspace.ts";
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
  withClasses,
  workspaceKey,
  writeOffset,
} from "./support.ts";

// Scene tests drive the page through the view: they click, type and submit,
// resolve the Commands that `update` runs, and check what the page shows.

const seeded = [
  upsertProject(project),
  upsertIssue(issue("issue_a", { title: "Fix the reader" })),
  upsertIssue(issue("issue_b", { title: "Ship it", status: "done" })),
];

/** A page that has read the seeded workspace. */
const live = Effect.map(HtmlScene.make(IssueTrackerPageNoDeps, props), (s) =>
  s.subscription(workspaceKey(), receivedViews(seeded)),
);

const pendingRow = withClasses("issue-row", "pending");

const wipNotice = "This project already has 3 issues in progress";

const chip = (name: RegExp) => HtmlLocator.role("button", { name });

describe("the workspace stream", () => {
  it.effect("the page waits for the circuit to catch up, then shows the rows", () =>
    Effect.gen(function* () {
      const s = yield* HtmlScene.make(IssueTrackerPageNoDeps, props);
      s.expect(Locator.text("Loading durable stream database…"))
        .toExist()
        .subscription(workspaceKey(), receivedViews(seeded))
        .expect(Locator.text("Loading durable stream database…"))
        .toBeAbsent()
        .expect(HtmlLocator.role("heading", { name: "Demo" }))
        .toExist()
        .expect(HtmlLocator.role("button", { name: "Fix the reader" }))
        .toExist()
        .expect(HtmlLocator.role("button", { name: "Ship it" }))
        .toExist();
    }),
  );

  it.effect("a lost connection shows the Offline badge until a read succeeds", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.subscription(connectionKey, Message.ChangedConnection({ isOnline: false }))
        .expect(Locator.text("Offline", { exact: true }))
        .toExist()
        .subscription(connectionKey, Message.ChangedConnection({ isOnline: true }))
        .expect(Locator.text("Offline", { exact: true }))
        .toBeAbsent();
    }),
  );

  it.effect("a failed read shows the error in place of the tracker", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.subscription(
        workspaceKey(),
        Message.FailedReadWorkspace({ error: "The workspace stream closed" }),
      )
        .expect(Locator.text("The workspace stream closed"))
        .toExist()
        .expect(HtmlLocator.role("heading", { name: "Demo" }))
        .toBeAbsent();
    }),
  );
});

describe("optimistic writes (A4)", () => {
  it.effect("a new issue shows faded at once and turns solid when its offset commits", () =>
    Effect.gen(function* () {
      const intent = Intent.CreateIssue({ projectId: project.id, title: "Write tests" });
      const s = yield* live;

      s.type(HtmlLocator.label("New issue title"), "Write tests")
        .submit(HtmlLocator.label("New issue title"))
        .expectExact(GenerateStamp.make({ intent }))
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-1") }))
        .expect(HtmlLocator.role("button", { name: "Write tests" }))
        .toExist()
        .expect(pendingRow)
        .toExist()
        .expect(pendingRow)
        .toHaveAttribute("aria-busy", "true")
        .expect(chip(/^All\s*2$/))
        .toExist()
        .expect(chip(/^Open\s*1$/))
        .toExist()
        .resolve(SendWrite, Message.SucceededSendWrite({ txid: "tx-1", awaitOffset: writeOffset }))
        // The server said yes, but only the stream confirms the write.
        .expect(pendingRow)
        .toExist()
        .subscription(
          workspaceKey(),
          // A Scene has no Model to read, so the snapshot replays the seed too.
          receivedViews(
            [...seeded, upsertIssue(issue("issue_abcdef12", { title: "Write tests" }))],
            true,
            emptyRows,
            writeOffset,
          ),
        )
        .expect(pendingRow)
        .toBeAbsent()
        .expect(HtmlLocator.role("button", { name: "Write tests" }))
        .toExist()
        .expect(chip(/^All\s*3$/))
        .toExist()
        .expect(chip(/^Open\s*2$/))
        .toExist();
    }),
  );

  it.effect("a refused status change rolls back and shows the server's message", () =>
    Effect.gen(function* () {
      const intent = Intent.UpdateIssue({ issueId: "issue_a", patch: { status: "in_progress" } });
      const s = yield* live;

      s.change(HtmlLocator.label("Status for Fix the reader"), "in_progress")
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-2") }))
        .expect(pendingRow)
        .toExist()
        .expect(Locator.inside(pendingRow, withClasses("status-pill")))
        .toHaveText("in progress")
        .resolve(SendWrite, Message.FailedSendWrite({ txid: "tx-2", error: wipNotice }))
        .expect(pendingRow)
        .toBeAbsent()
        .expect(Locator.text(wipNotice))
        .toExist()
        .expect(HtmlLocator.label("Status for Fix the reader"))
        .toHaveValue("open")
        .expectExact(WaitBeforeNoticeDismissal.make({ noticeId: 0 }))
        .resolve(
          WaitBeforeNoticeDismissal,
          Message.CompletedWaitBeforeNoticeDismissal({ noticeId: 0 }),
        )
        .expect(Locator.text(wipNotice))
        .toBeAbsent();
    }),
  );
});

describe("the status filter (A2)", () => {
  it.effect("the chips count each status, and a filter with no rows says so", () =>
    Effect.gen(function* () {
      const s = yield* live;
      s.expect(chip(/^All\s*2$/))
        .toHaveAttribute("aria-pressed", "true")
        .expect(chip(/^Open\s*1$/))
        .toExist()
        .expect(chip(/^In progress\s*0\/3$/))
        .toExist()
        .expect(chip(/^Done\s*1$/))
        .toExist()
        .click(chip(/^Done/))
        .expect(HtmlLocator.role("button", { name: "Ship it" }))
        .toExist()
        .expect(HtmlLocator.role("button", { name: "Fix the reader" }))
        .toBeAbsent()
        .click(chip(/^In progress/))
        .expect(Locator.text("No issues with this status."))
        .toExist();
    }),
  );
});
