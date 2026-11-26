/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides the real SendWrite over its own fake server. */
import { Story } from "@effect/ui/testing";
import { Effect, Layer, Option } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import { expect, test } from "vitest";
import { SendWrite } from "../src/command.ts";
import { Intent, toPendingWrite } from "../src/domain/intent.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps } from "../src/page.ts";
import { props, stamp } from "./support.ts";

// The real SendWrite against a fake server, then its message through the page.

const server = (status: number, body: string) =>
  Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request) =>
      Effect.succeed(HttpClientResponse.fromWeb(request, new Response(body, { status }))),
    ),
  );

const intent = Intent.CreateIssue({ projectId: "p1", title: "Ship" });

const sent = (status: number, body: string) =>
  Effect.gen(function* () {
    const pending = toPendingWrite(intent, stamp("tx-1"), Option.some("Ada"));
    const answer = yield* SendWrite.make({ workspaceId: "main", pending }).effect;

    const s = Story.start(IssueTrackerPageNoDeps, props)
      .send(Message.CompletedGenerateStamp({ intent, stamp: stamp("tx-1") }))
      .resolve(SendWrite, answer);

    return s.model;
  }).pipe(Effect.provide(SendWrite.layer.pipe(Layer.provide(server(status, body)))));

test.each(["not JSON", "{}", ""])(
  "an accepted write with the body %j leaves no pending row and no notice",
  (body) =>
    Effect.gen(function* () {
      const model = yield* sent(201, body);
      expect(model.pending).toEqual([]);
      expect(model.notices).toEqual([]);
    }).pipe(Effect.runPromise),
);

test("a refused write with an undecodable body leaves a notice", () =>
  Effect.gen(function* () {
    const model = yield* sent(500, "not JSON");
    expect(model.pending).toEqual([]);
    expect(model.notices).toEqual([{ id: 0, message: "Request failed with status 500" }]);
  }).pipe(Effect.runPromise));
