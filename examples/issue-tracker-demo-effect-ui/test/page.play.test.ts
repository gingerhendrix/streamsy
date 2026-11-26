/* oxlint-disable effecttsgo/strict-effect-provide -- The test builds the base API in process over the page's memory store. */
import { BunCrypto, BunHttpServer } from "@effect/platform-bun";
import { Component } from "@effect/ui";
import { HtmlLocator, HtmlPlay } from "@effect/ui/html/testing";
import { Locator, TestHost } from "@effect/ui/testing";
import { describe, it } from "@effect/vitest";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { Array, Effect, Layer, Option, Record } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse, HttpRouter } from "effect/http";
import { KeyValueStore } from "effect/persistence";
import { ApiLive, ApiNotFoundLive } from "issue-tracker-demo/server/api.ts";
import { IssueTrackerLive, SeedLive } from "issue-tracker-demo/server/issue-tracker.ts";
import { Workspaces as ServerWorkspaces } from "issue-tracker-demo/server/streams.ts";
import { Clipboard } from "@effect/platform-browser";
import { expect } from "vitest";
import { IssueTrackerPageNoDeps, pageLayer } from "../src/page.ts";
import { Connection, PageLocation } from "../src/services.ts";
import { Workspaces } from "../src/workspace-views.ts";
import { props, withClasses } from "./support.ts";

// A Play mounts the page on TestHost and runs it for real: the Subscription
// opens `View.live` over a memory host, and the Commands post to the base
// server's own API handler, which appends to that same memory host. No
// network and no child process.

/** The base server's tracker over one memory store, seeded with `main`. */
const ServerLive = SeedLive.pipe(
  Layer.provideMerge(IssueTrackerLive),
  Layer.provideMerge(MemoryStorage.layer(Streamsy.group(ServerWorkspaces))),
  Layer.provideMerge(BunCrypto.layerSecureRandom),
);

/** The base server's JSON API as the page's HTTP client, over the same store. */
const ApiClientLive = Layer.effect(
  HttpClient.HttpClient,
  Effect.gen(function* () {
    const services = yield* Effect.context<
      Layer.Success<typeof IssueTrackerLive> | ServerWorkspaces
    >();

    const { handler, dispose } = HttpRouter.toWebHandler(
      Layer.mergeAll(ApiLive, ApiNotFoundLive).pipe(
        Layer.provide(Layer.succeedContext(services)),
        Layer.provide(BunHttpServer.layerHttpServices),
      ),
      { disableLogger: true },
    );

    yield* Effect.addFinalizer(() => Effect.promise(dispose));

    const client = HttpClient.make((request) =>
      HttpClientRequest.toWeb(request).pipe(
        Effect.flatMap((web) => Effect.promise(() => handler(web))),
        Effect.map((response) => HttpClientResponse.fromWeb(request, response)),
        Effect.orDie,
      ),
    );

    return client.pipe(HttpClient.mapRequest(HttpClientRequest.prependUrl("http://localhost")));
  }),
);

/** The page's own declaration of the workspace stream, served by the server's store. */
const PageStreamsLive = Layer.effect(
  Workspaces,
  Effect.map(Effect.service(ServerWorkspaces), (workspaces) => workspaces),
);

const PlatformLive = Layer.mergeAll(
  ApiClientLive,
  BunCrypto.layerSecureRandom,
  KeyValueStore.layerMemory,
  Layer.succeed(
    Clipboard.Clipboard,
    Clipboard.make({
      readString: Effect.succeed(""),
      writeString: () => Effect.void,
      read: Effect.succeed([]),
      write: () => Effect.void,
    }),
  ),
  Layer.succeed(PageLocation, {
    href: Effect.succeed("http://localhost/"),
    load: () => Effect.void,
  }),
);

/** The page with its real Commands and an always-online reader. */
const PageTest = IssueTrackerPageNoDeps.pipe(
  Component.provide(Layer.merge(pageLayer, Connection.layerAlwaysOnline)),
);

const TestLive = Layer.mergeAll(TestHost.layer(), PageStreamsLive, PlatformLive).pipe(
  Layer.provideMerge(ServerLive),
);

const issueTitle = (title: string) => HtmlLocator.role("button", { name: title });

it.layer(TestLive, { buildPerTest: true })("the page as a Play", (layered) => {
  describe("over the base API and a memory host", () => {
    layered.effect("replays main, shows a new issue, and confirms it from the stream", () =>
      Effect.gen(function* () {
        const play = yield* HtmlPlay.make(PageTest, props);

        // The seed: two projects, and the first project's issues.
        yield* play.expect(HtmlLocator.role("heading", { name: "Streamsy Demo" })).toExist();
        yield* play.expect(withClasses("project-button")).toHaveCount(2);

        yield* play.type(HtmlLocator.label("New issue title"), "Played issue");
        yield* play.submit(HtmlLocator.label("New issue title"));
        yield* play.expect(issueTitle("Played issue")).toExist();

        // The write reached the API, and the stream has confirmed it.
        const model = play.root.model();
        expect(model?.pending).toEqual([]);
        expect(Array.map(Record.values(model?.rows.issues ?? {}), (row) => row.title)).toContain(
          "Played issue",
        );
        yield* play.expect(withClasses("issue-row", "pending")).toHaveCount(0);
      }),
    );

    layered.effect("shows another writer's change live", () =>
      Effect.gen(function* () {
        const play = yield* HtmlPlay.make(PageTest, props);
        yield* play.expect(HtmlLocator.role("heading", { name: "Streamsy Demo" })).toExist();

        // A second tab: a write straight to the API.
        const client = yield* HttpClient.HttpClient;

        const project = Array.findFirst(
          Record.values(play.root.model()?.rows.projects ?? {}),
          ({ name }) => name === "Streamsy Demo",
        );

        yield* client
          .execute(
            HttpClientRequest.post("/api/w/main/issues").pipe(
              HttpClientRequest.bodyJsonUnsafe({
                projectId: Option.getOrThrow(project).id,
                title: "From tab two",
              }),
            ),
          )
          .pipe(Effect.flatMap((response) => Effect.sync(() => expect(response.status).toBe(201))));

        yield* play.expect(issueTitle("From tab two")).toExist();
      }),
    );

    layered.effect("a refused write rolls back and shows the server's message", () =>
      Effect.gen(function* () {
        const play = yield* HtmlPlay.make(PageTest, props);
        yield* play.expect(HtmlLocator.role("heading", { name: "Streamsy Demo" })).toExist();

        // "Streamsy Demo" has two of three in-progress places taken. The
        // first move fills the last place; the second is refused.
        yield* play.type(HtmlLocator.label("New issue title"), "First to move");
        yield* play.submit(HtmlLocator.label("New issue title"));
        yield* play.type(HtmlLocator.label("New issue title"), "Second to move");
        yield* play.submit(HtmlLocator.label("New issue title"));

        yield* play.change(HtmlLocator.label("Status for First to move"), "in_progress");
        yield* play.expect(Locator.text("Change rejected")).toBeAbsent();
        yield* play.change(HtmlLocator.label("Status for Second to move"), "in_progress");

        yield* play.expect(Locator.text("Change rejected")).toExist();
        yield* play.expect(withClasses("issue-row", "pending")).toHaveCount(0);
        yield* play.expect(HtmlLocator.label("Status for Second to move")).toHaveValue("open");
        yield* play
          .expect(HtmlLocator.label("Status for First to move"))
          .toHaveValue("in_progress");
      }),
    );
  });
});
