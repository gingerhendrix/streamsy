/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own HTTP transport and memory host. */
import { Component } from "effect/ui";
import { HtmlPlay } from "effect/ui/html/testing";
import { TestHost } from "effect/ui/testing";
import { MemoryStorage } from "@streamsy/core";
import { Effect, Layer } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { TestClock } from "effect/testing";
import { expect, test } from "vitest";
import { Intent } from "../src/domain/intent.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps, pageLayer } from "../src/page.ts";
import { Workspaces, workspaceStreams } from "../src/workspace-views.ts";
import { platformTest, project, props, stamp } from "./support.ts";
import { DurableState } from "@streamsy/core";

const Page = Component.provide(IssueTrackerPageNoDeps, pageLayer);

const send = (status: number, body: string) => {
  const server = Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request) =>
      Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body, { status }))),
    ),
  );

  return Effect.gen(function* () {
    const state = yield* Workspaces;
    yield* state.at(props).create();
    yield* state
      .at(props)
      .append(DurableState.changes(Workspaces, [DurableState.upsert("project", project)]));
    const play = yield* HtmlPlay.make(Page, props);
    const intent = Intent.CreateIssue({ projectId: project.id, title: "Ship" });
    play.root.send(Message.CompletedGenerateStamp({ intent, stamp: stamp() }));
    yield* TestHost.settle;
    yield* TestClock.adjust("3200 millis");

    return play.root.model()?.notices;
  }).pipe(
    Effect.scoped,
    Effect.provide(
      Layer.mergeAll(
        server,
        platformTest,
        TestHost.layer(),
        TestClock.layer(),
        MemoryStorage.layer(workspaceStreams),
      ),
    ),
    Effect.runPromise,
  );
};

test.each([
  "not JSON",
  "{}",
  "",
  // A shared-contract answer without its optional token.
  '{"awaitOffset":"0000000000000001_0000000000000000","txid":"tx_contract"}',
])("a success with a malformed token response %j reports an unknown outcome", (body) =>
  Effect.gen(function* () {
    const notices = yield* Effect.promise(() => send(201, body));
    // A body that fails to decode is not a transient HTTP error, so it is not sent again.
    expect(notices).toEqual([
      {
        id: 0,
        message: expect.stringMatching(
          /^The outcome of mutation issues\/CreateIssue \(txid [^)]+\) is unknown after 1 attempt$/,
        ),
      },
    ]);
  }).pipe(Effect.runPromise),
);

test("a transient server error is sent again until the default schedule runs out", () =>
  Effect.gen(function* () {
    const notices = yield* Effect.promise(() => send(503, "unavailable"));
    // `retry.while` is `HttpClient.isTransientError`, and the default schedule runs 5 more attempts.
    expect(notices).toEqual([
      {
        id: 0,
        message: expect.stringMatching(
          /^The outcome of mutation issues\/CreateIssue \(txid [^)]+\) is unknown after 6 attempts$/,
        ),
      },
    ]);
  }).pipe(Effect.runPromise));

test("a refusal with an undecodable body keeps its HTTP status", () =>
  Effect.gen(function* () {
    const notices = yield* Effect.promise(() => send(422, "not JSON"));
    expect(notices).toEqual([{ id: 0, message: "Request failed with status 422" }]);
  }).pipe(Effect.runPromise));
