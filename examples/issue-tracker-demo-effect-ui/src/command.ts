import { Command, Component } from "@effect/ui";
import { Html, HtmlCommand } from "@effect/ui/html";
import { Clipboard } from "@effect/platform-browser";
import { WorkspaceCreated } from "@streamsy/issue-tracker-demo-contract/api-schema";
import { DateTime, Duration, Effect, Schema } from "effect";
import { SecureRandom } from "effect/crypto";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { KeyValueStore } from "effect/persistence";
import { Intent } from "./domain/intent.ts";
import { displayNameKey, workspaceHref } from "./domain/links.ts";
import { Message } from "./message.ts";
import { PageLocation } from "./services.ts";

// Every Command returns a Message, or `Component.noop`, and never fails. A
// Command that reaches a service is a `Command.Service`, and its Layer
// captures the service. The page provides these Layers in `page.ts`.

/** How long a notice stays on the page. */
const noticeDuration = Duration.seconds(4);

// WRITES

/**
 * Make the ids, txid and time for one write. A browser without Web Crypto
 * cannot run the page at all, so a crypto failure is a defect.
 */
export class GenerateStamp extends Command.Service<GenerateStamp>()("issues/GenerateStamp", {
  args: { intent: Intent },
  success: Message,
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const crypto = yield* SecureRandom.SecureRandom;

      return ({ intent }) =>
        Effect.gen(function* () {
          const entropy = yield* crypto.uuidV4();
          const at = DateTime.formatIso(yield* DateTime.now);

          return Message.CompletedGenerateStamp({ intent, stamp: { entropy, at } });
        }).pipe(Effect.orDie);
    }),
  );
}

export const WaitBeforeNoticeDismissal = Command.make(
  "WaitBeforeNoticeDismissal",
  { args: { noticeId: Schema.Int } },
  ({ noticeId }) =>
    Effect.sleep(noticeDuration).pipe(
      Effect.as(Message.CompletedWaitBeforeNoticeDismissal({ noticeId })),
    ),
);

// TITLE FIELD

/** The title field of one issue, by issue id. */
export const TitleDraft = Html.ref("TitleDraft", "input");

/** Focus the title field once the render that opened it is committed. */
export const focusTitleDraft = (issueId: string) =>
  HtmlCommand.focus(TitleDraft.at(issueId), () => Component.noop);

// DISPLAY NAME

/** The saved display name, for the props. A storage failure starts anonymous. */
export const readDisplayName = KeyValueStore.KeyValueStore.pipe(
  Effect.flatMap((store) => store.get(displayNameKey)),
  Effect.map((saved) => saved ?? ""),
  Effect.orElseSucceed(() => ""),
);

/** Keep the name in `localStorage`. A storage failure only loses the name for the next visit. */
export class SaveDisplayName extends Command.Service<SaveDisplayName>()("issues/SaveDisplayName", {
  args: { name: Schema.String },
  success: Component.Noop,
  // Only the last name typed matters.
  mode: "switch",
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const store = yield* KeyValueStore.KeyValueStore;

      return ({ name }) =>
        (name.trim() === ""
          ? store.remove(displayNameKey)
          : store.set(displayNameKey, name.trim())
        ).pipe(Effect.ignore, Effect.as(Component.noop));
    }),
  );
}

// SHARE CONTROLS

export class CopyLink extends Command.Service<CopyLink>()("issues/CopyLink", {
  args: {},
  success: Message,
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const clipboard = yield* Clipboard.Clipboard;
      const location = yield* PageLocation;

      return () =>
        Effect.gen(function* () {
          yield* clipboard.writeString(yield* location.href);

          return Message.SucceededCopyLink();
        }).pipe(
          Effect.catch((error) => Effect.succeed(Message.FailedCopyLink({ error: error.message }))),
        );
    }),
  );
}

export const WaitBeforeCopiedReset = Command.make("WaitBeforeCopiedReset", { args: {} }, () =>
  Effect.sleep(Duration.millis(1500)).pipe(Effect.as(Message.CompletedWaitBeforeCopiedReset())),
);

/** Create a fresh shared workspace on the server. */
export class CreateWorkspace extends Command.Service<CreateWorkspace>()("issues/CreateWorkspace", {
  args: {},
  success: Message,
}) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;

      return () =>
        Effect.gen(function* () {
          const response = yield* client
            .execute(HttpClientRequest.post("/api/workspaces"))
            .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk));

          const { id } = yield* HttpClientResponse.schemaBodyJson(WorkspaceCreated)(response);

          return Message.SucceededCreateWorkspace({ workspaceId: id });
        }).pipe(
          Effect.orElseSucceed(() =>
            Message.FailedCreateWorkspace({ error: "Unable to create a workspace" }),
          ),
        );
    }),
  );
}

/** Switching workspace is a full navigation: one workspace for each page load. */
export class NavigateToWorkspace extends Command.Service<NavigateToWorkspace>()(
  "issues/NavigateToWorkspace",
  { args: { workspaceId: Schema.String }, success: Component.Noop },
) {
  static readonly layer = this.toLayer(
    Effect.gen(function* () {
      const location = yield* PageLocation;

      return ({ workspaceId }) =>
        location.load(workspaceHref(workspaceId)).pipe(Effect.as(Component.noop));
    }),
  );
}
