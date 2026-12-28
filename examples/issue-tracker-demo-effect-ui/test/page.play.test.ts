/* oxlint-disable effecttsgo/strict-effect-provide -- The test builds the base API in process over the page's memory store. */
import { BunCrypto, BunHttpServer } from "@effect/platform-bun";
import { Component } from "effect/ui";
import { HtmlLocator, HtmlPlay } from "effect/ui/html/testing";
import { Locator, TestHost } from "effect/ui/testing";
import { describe, it } from "@effect/vitest";
import { MemoryStorage, Streamsy } from "@streamsy/core";
import { Effect, Layer } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse, HttpRouter } from "effect/http";
import { ApiLive, ApiNotFoundLive } from "issue-tracker-demo/server/api.ts";
import { IssueTrackerLive, SeedLive } from "issue-tracker-demo/server/issue-tracker.ts";
import { Workspaces as ServerWorkspaces } from "issue-tracker-demo/server/streams.ts";
import { expect } from "vitest";
import { IssueTrackerPageNoDeps, pageLayer } from "../src/page.ts";
import { Workspace, Workspaces } from "../src/workspace-views.ts";
import { platformTest, props, withClasses } from "./support.ts";

// Live follows the memory host that receives writes from the in-process API.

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

/** The page with its real Live queries and mutations on the server's memory store. */
const PageTest = Component.provide(IssueTrackerPageNoDeps, pageLayer);

const TestLive = Layer.mergeAll(
  TestHost.layer(),
  PageStreamsLive,
  ApiClientLive,
  platformTest,
).pipe(Layer.provideMerge(ServerLive));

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
        expect(play.root.entry(Workspace, props)?.stored).toMatchObject({
          value: {
            pending: false,
            rows: {
              visibleIssues: expect.arrayContaining([
                expect.objectContaining({ title: "Played issue" }),
              ]),
            },
          },
        });
        yield* play.expect(withClasses("issue-row", "pending")).toHaveCount(0);
      }),
    );

    layered.effect("selects a created project and confirms anonymous and named comments", () =>
      Effect.gen(function* () {
        const play = yield* HtmlPlay.make(PageTest, { ...props, initialDisplayName: "" });
        yield* play.type(HtmlLocator.label("Project name"), "Play project");
        yield* play.submit(HtmlLocator.label("Project name"));
        yield* play.expect(HtmlLocator.role("heading", { name: "Play project" })).toExist();
        yield* play.type(HtmlLocator.label("New issue title"), "Play issue");
        yield* play.submit(HtmlLocator.label("New issue title"));
        const comment = HtmlLocator.label("Comment on Play issue");
        yield* play.type(comment, "Anonymous note");
        yield* play.submit(comment);

        yield* play.type(HtmlLocator.label("Your display name"), "Ada");
        yield* play.type(comment, "Named note");
        yield* play.submit(comment);

        expect(play.root.entry(Workspace, props)?.stored).toMatchObject({
          value: {
            pending: false,
            rows: {
              comments: expect.arrayContaining([
                expect.objectContaining({ author: "anonymous", body: "Anonymous note" }),
                expect.objectContaining({ author: "Ada", body: "Named note" }),
              ]),
              visibleIssues: expect.arrayContaining([
                expect.objectContaining({
                  title: "Play issue",
                  project: expect.objectContaining({ name: "Play project" }),
                }),
              ]),
            },
          },
        });
      }),
    );

    layered.effect("shows another writer's change live", () =>
      Effect.gen(function* () {
        const play = yield* HtmlPlay.make(PageTest, props);
        yield* play.expect(HtmlLocator.role("heading", { name: "Streamsy Demo" })).toExist();

        // A second tab: a write straight to the API.
        const client = yield* HttpClient.HttpClient;

        yield* client
          .execute(
            HttpClientRequest.post("/api/w/main/issues").pipe(
              HttpClientRequest.bodyJsonUnsafe({
                projectId: "proj_streamsy",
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
        yield* play.expect(Locator.text("Change rejected", { exact: false })).toBeAbsent();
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
