import { HtmlLocator, HtmlScene } from "effect/ui/html/testing";
import { Locator } from "effect/ui/testing";
import { describe, it } from "@effect/vitest";
import { Effect } from "effect";
import { GenerateStamp, WaitBeforeNoticeDismissal } from "../src/command.ts";
import { Intent } from "../src/domain/intent.ts";
import { StreamGone, StreamId, StreamNotFound } from "@streamsy/core";
import { SyncStreamFault } from "@streamsy/sync";
import { CreateIssue, UpdateIssue, WriteRefused } from "../src/live-mutations.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps } from "../src/page.ts";
import {
  issue,
  nth,
  project,
  props,
  workspaceResult,
  status,
  stamp,
  upsertIssue,
  upsertProject,
  withClasses,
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
  s.loaded("status", status()).loaded("workspace", workspaceResult(seeded)),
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
        .loaded("workspace", workspaceResult(seeded))
        .loaded("status", status())
        .expect(Locator.text("Loading durable stream database…", { exact: false }))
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
      s.loaded("status", status(false))
        .expect(Locator.text("Offline", { exact: true }))
        .toExist()
        .loaded("status", status())
        .expect(Locator.text("Offline", { exact: true }))
        .toBeAbsent();
    }),
  );

  it.effect("a failed read shows the error in place of the tracker", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const id = StreamId.make("workspace/main");
      const failure = new SyncStreamFault({ stream: id, reason: new StreamGone({ id }) });
      s.loadFailed("workspace", failure)
        .expect(Locator.text(failure.message))
        .toExist()
        .expect(HtmlLocator.role("heading", { name: "Demo" }))
        .toBeAbsent();
    }),
  );

  it.effect("a missing input stream names the stream", () =>
    Effect.gen(function* () {
      const s = yield* live;
      const id = StreamId.make("workspace/main");
      s.loadFailed(
        "workspace",
        new SyncStreamFault({ stream: id, reason: new StreamNotFound({ id }) }),
      )
        .expect(Locator.text("Input stream workspace/main is missing"))
        .toExist();
    }),
  );
});

describe("optimistic writes (A4)", () => {
  it.effect("a new issue shows faded at once and turns solid when its offset commits", () =>
    Effect.gen(function* () {
      const intent = Intent.CreateIssue({ projectId: project.id, title: "Write tests" });
      const s = yield* live;
      const written = [...seeded, upsertIssue(issue("issue_abcdef12", { title: "Write tests" }))];

      s.type(HtmlLocator.label("New issue title"), "Write tests")
        .submit(HtmlLocator.label("New issue title"))
        .expectExact(GenerateStamp.make({ intent }))
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp() }))
        .loaded("workspace", workspaceResult(written, true))
        .expect(HtmlLocator.role("button", { name: "Write tests" }))
        .toExist()
        .expect(pendingRow)
        .toExist()
        .expect(nth(pendingRow, 0))
        .toHaveAttribute("aria-busy", "true")
        .expect(chip(/^All\s*2$/))
        .toExist()
        .expect(chip(/^Open\s*1$/))
        .toExist()
        .loaded("workspace", workspaceResult(written))
        .resolve(CreateIssue, undefined)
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
        .resolve(GenerateStamp, Message.CompletedGenerateStamp({ intent, stamp: stamp() }))
        .loaded(
          "workspace",
          workspaceResult(
            [
              ...seeded,
              upsertIssue(issue("issue_a", { title: "Fix the reader", status: "in_progress" })),
            ],
            true,
          ),
        )
        .expect(pendingRow)
        .toExist()
        .expect(HtmlLocator.label("Status for Fix the reader"))
        .toHaveValue("in_progress")
        .loaded("workspace", workspaceResult(seeded))
        .fail(UpdateIssue, new WriteRefused({ message: wipNotice }))
        .expect(pendingRow)
        .toBeAbsent()
        .expect(Locator.text(wipNotice, { exact: false }))
        .toExist()
        .expect(HtmlLocator.label("Status for Fix the reader"))
        .toHaveValue("open")
        .expectExact(WaitBeforeNoticeDismissal.make({ noticeId: 0 }))
        .resolve(
          WaitBeforeNoticeDismissal,
          Message.CompletedWaitBeforeNoticeDismissal({ noticeId: 0 }),
        )
        .expect(Locator.text(wipNotice, { exact: false }))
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
        .expect(Locator.text("No issues with this status.", { exact: false }))
        .toExist();
    }),
  );
});
