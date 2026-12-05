// @vitest-environment node
/* oxlint-disable effecttsgo/strict-effect-provide -- The smoke tests own the HTTP client, child process and renderer. */
/* oxlint-disable effecttsgo/global-fetch -- Native requests let these probes control and observe the long polls. */
import { BunServices } from "@effect/platform-bun";
import { Component } from "effect/ui";
import { HtmlPlay, HtmlScene } from "effect/ui/html/testing";
import { Locator, TestHost } from "effect/ui/testing";
import { Offset } from "@streamsy/core";
import { Sync } from "@streamsy/sync";
import { Written as ContractWritten } from "@streamsy/issue-tracker-demo-contract/api-schema";
import {
  decodeStateEvents,
  issueStatuses,
} from "@streamsy/issue-tracker-demo-contract/state-schema";
import { spawnServer } from "@streamsy/test-support/server";
import {
  Array,
  Deferred,
  Effect,
  Exit,
  Layer,
  Option,
  Predicate,
  Record,
  Schema,
  Scope,
} from "effect";
import { AsyncResult } from "effect/reactivity";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { afterAll, afterEach, beforeAll, expect, test, vi } from "vitest";
import { Intent } from "../src/domain/intent.ts";
import { Message } from "../src/message.ts";
import { IssueTrackerPageNoDeps, pageLayer } from "../src/page.ts";
import { layerRemote } from "../src/services.ts";
import { Workspace, Workspaces } from "../src/workspace-views.ts";
import {
  applyChanges,
  commentsOn,
  emptyRows,
  issueCountByProject,
  issuesIn,
  statusCounts,
  visibleIssues,
  workspaceView,
} from "./selectors.ts";
import { nth, platformTest, props, stamp, status, withClasses } from "./support.ts";

// The base server always returns the token that the shared contract leaves optional.
const Written = Schema.Struct({ ...ContractWritten.fields, token: Sync.Token });

type Written = typeof Written.Type;

const nativeFetch = globalThis.fetch;

const serverScope = Scope.makeUnsafe();

let origin: string;

beforeAll(
  () =>
    spawnServer({
      cwd: "../issue-tracker-demo",
      entry: "server/index.ts",
      env: { NODE_ENV: "production", ISSUE_TRACKER_DB: ":memory:" },
    }).pipe(
      Effect.tap((server) =>
        Effect.sync(() => {
          origin = server.url;
        }),
      ),
      Scope.provide(serverScope),
      Effect.provide([BunServices.layer, FetchHttpClient.layer]),
      Effect.runPromise,
    ),
  15_000,
);

afterAll(() => Effect.runPromise(Scope.close(serverScope, Exit.void)), 15_000);

afterEach(() => vi.unstubAllGlobals());

const requestUrl = (input: RequestInfo | URL) =>
  new URL(Predicate.isString(input) ? input : input instanceof URL ? input.href : input.url);

const params = { workspaceId: props.workspaceId };

const stream = Workspaces.address(params).id;

const mount = () => {
  const client = Layer.effect(
    HttpClient.HttpClient,
    Effect.map(
      HttpClient.HttpClient,
      HttpClient.mapRequest((request) =>
        request.url.startsWith("/") ? HttpClientRequest.prependUrl(origin)(request) : request,
      ),
    ),
  );

  const page = Component.provide(
    IssueTrackerPageNoDeps,
    pageLayer.pipe(Layer.provide(layerRemote(`${origin}/streams`)), Layer.provide(client)),
    {
      onFailure: () =>
        Message.FailedReadWorkspace({ error: "Unable to open the workspace stream" }),
    },
  );

  return HtmlPlay.make(page, props);
};

type Page = Effect.Success<ReturnType<typeof mount>>;

const current = (page: Page) => {
  const stored = page.root.entry(Workspace, params)?.stored;

  return stored !== undefined && AsyncResult.isSuccess(stored) ? stored.value : undefined;
};

const until = (label: string, done: () => boolean) =>
  Effect.gen(function* () {
    while (true) {
      yield* TestHost.settle;

      if (done()) return;
      yield* Effect.sleep("5 millis");
    }
  }).pipe(
    Effect.timeoutOrElse({ duration: "4 seconds", orElse: () => Effect.die(new Error(label)) }),
  );

const hookedFetch = Object.assign(
  (input: RequestInfo | URL, options?: RequestInit) => globalThis.fetch(input, options),
  nativeFetch,
);

const testLayer = Layer.mergeAll(
  TestHost.layer(),
  FetchHttpClient.layer.pipe(Layer.provide(Layer.succeed(FetchHttpClient.Fetch, hookedFetch))),
  platformTest,
);

const run = <A, E>(body: Effect.Effect<A, E, Layer.Success<typeof testLayer> | Scope.Scope>) =>
  body.pipe(Effect.scoped, Effect.provide(testLayer), Effect.runPromise);

const write = (method: "POST" | "PATCH", path: string, body: Schema.Json) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;

    const response = yield* client
      .execute(
        HttpClientRequest.make(method)(`${origin}/api/w/main/${path}`).pipe(
          HttpClientRequest.bodyJsonUnsafe(body),
        ),
      )
      .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk));

    return yield* HttpClientResponse.schemaBodyJson(Written)(response);
  });

test("replays the workspace and matches the original selectors after every API write", () =>
  run(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      const page = yield* mount();

      const verify = (offset?: string) =>
        Effect.gen(function* () {
          yield* until("workspace caught up", () => {
            const result = current(page);

            return (
              result !== undefined &&
              (offset === undefined || Offset.compare(result.offsets[stream], offset) >= 0)
            );
          });

          const response = yield* client.get(`${origin}/streams/workspace/main?offset=-1`, {
            headers: { "cache-control": "no-cache" },
          });

          expect(response.headers["stream-up-to-date"]).toBe("true");

          const events = yield* response.json.pipe(
            Effect.map(decodeStateEvents),
            Effect.flatMap(Effect.fromResult),
          );

          const rows = applyChanges(emptyRows, events);
          const original = workspaceView(rows);
          const result = current(page)!;
          expect(result.rows.projects).toEqual(expect.arrayContaining(original.projects));
          expect(result.rows.visibleIssues).toHaveLength(original.issues.length);
          expect(result.rows.visibleIssues).toEqual(
            expect.arrayContaining(
              Array.map(original.issues, (row) => expect.objectContaining(row)),
            ),
          );
          expect(result.rows.comments).toHaveLength(original.comments.length);
          expect(result.rows.comments).toEqual(expect.arrayContaining(original.comments));
          expect(page.root.model()?.confirmedCounts.issueCountByProject).toEqual(
            issueCountByProject(original),
          );

          const expectedGroups = Array.flatMap(Record.keys(rows.projects), (projectId) => {
            const counts = statusCounts(issuesIn(original, projectId));

            return Array.flatMap(issueStatuses, (issueStatus) =>
              counts[issueStatus] === 0
                ? []
                : [{ projectId, status: issueStatus, count: counts[issueStatus] }],
            );
          });

          expect(result.rows.statusCounts).toHaveLength(expectedGroups.length);
          expect(result.rows.statusCounts).toEqual(expect.arrayContaining(expectedGroups));

          for (const filter of ["all", ...issueStatuses] as const) {
            const model = {
              ...page.root.model()!,
              filter,
              maybeSelectedProjectId: Option.some("proj_views"),
            };

            const scene = HtmlScene.start(IssueTrackerPageNoDeps, props)
              .given(model)
              .loaded("workspace", result)
              .loaded("status", status());

            const issues = visibleIssues(issuesIn(original, "proj_views"), filter);

            if (rows.projects["proj_views"] === undefined) continue;
            Array.forEach(issues, (row, index) => {
              const article = nth(withClasses("issue-row"), index);
              scene
                .expect(Locator.inside(article, withClasses("issue-title-button")))
                .toHaveText(row.title);
              Array.forEach(commentsOn(original, row.id), (comment, commentIndex) => {
                scene
                  .expect(nth(Locator.inside(article, withClasses("comment")), commentIndex))
                  .toHaveText(new RegExp(`${comment.body}$`));
              });
            });
            scene.expect(withClasses("issue-row")).toHaveCount(issues.length);
          }
        });

      yield* verify();

      const writes = [
        ["POST", "projects", { id: "proj_views", name: "Views" }],
        ["POST", "issues", { id: "issue_views_a", projectId: "proj_views", title: "Replay" }],
        ["POST", "issues", { id: "issue_views_b", projectId: "proj_views", title: "Steady state" }],
        ["PATCH", "issues/issue_views_a", { status: "done" }],
        ["POST", "comments", { id: "comment_views_a", issueId: "issue_views_a", body: "First" }],
        ["POST", "comments", { id: "comment_views_b", issueId: "issue_views_a", body: "Second" }],
      ] as const;

      for (const [method, path, body] of writes) {
        const receipt = yield* write(method, path, body);
        expect(receipt.token).toEqual({ stream, offset: receipt.awaitOffset });
        yield* verify(receipt.token.offset);
      }
    }),
  ));

test("waits for catch-up and aborts the long poll when the page unmounts", () =>
  run(
    Effect.gen(function* () {
      let active = 0;
      let aborted = 0;
      const gate = yield* Deferred.make<void>();
      // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- The native fetch callback waits on this promise.
      const head = Effect.runPromise(Deferred.await(gate));

      vi.stubGlobal("fetch", (input: RequestInfo | URL, options?: RequestInit) => {
        if (options?.method === "HEAD") return head.then(() => nativeFetch(input, options));

        if (requestUrl(input).searchParams.get("live") !== "long-poll")
          return nativeFetch(input, options);
        active++;

        return nativeFetch(input, options).finally(() => {
          active--;

          if (options?.signal?.aborted) aborted++;
        });
      });

      yield* Effect.scoped(
        Effect.gen(function* () {
          const page = yield* mount();
          expect(page.root.text()).toContain("Loading durable stream database…");
          expect(current(page)).toBeUndefined();
          yield* Deferred.succeed(gate, undefined);
          yield* until("parked long poll", () => current(page) !== undefined && active === 1);
        }),
      ).pipe(Effect.ensuring(Deferred.succeed(gate, undefined)));

      yield* until("reader aborted", () => active === 0);
      expect(aborted).toBe(1);
    }),
  ));

test.each(["HEAD", "GET"])("renders a terminal %s failure in the page", (method) =>
  run(
    Effect.gen(function* () {
      vi.stubGlobal("fetch", (input: RequestInfo | URL, options?: RequestInit) =>
        options?.method === method && requestUrl(input).pathname === "/streams/workspace/main"
          ? Promise.resolve(new Response(null, { status: 404 }))
          : nativeFetch(input, options),
      );
      const page = yield* mount();
      yield* until("typed read failure", () =>
        page.root.text().includes("Input stream workspace/main is missing"),
      );
      expect(page.root.text()).not.toContain("Loading durable stream database…");
    }),
  ),
);

test.each([true, false])(
  "the token confirms when the response arrives first = %s",
  (responseFirst) =>
    run(
      Effect.gen(function* () {
        const gate = yield* Deferred.make<void>();
        // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- The native fetch callback waits on this promise.
        const released = Effect.runPromise(Deferred.await(gate));
        let receipt: Written | undefined;
        let currentOffset: string | undefined;
        const entropy = responseFirst ? "face0001" : "face0002";
        const id = `issue_${entropy}`;
        const title = `Confirm ${entropy}`;
        const decodeWritten = Schema.decodeUnknownPromise(Written);

        vi.stubGlobal("fetch", (input: RequestInfo | URL, options?: RequestInit) => {
          const url = requestUrl(input);

          if (options?.method === "POST" && url.pathname === "/api/w/main/issues")
            return nativeFetch(input, options).then((response) =>
              response
                .clone()
                .json()
                .then(decodeWritten)
                .then((value) => {
                  receipt = value;

                  return responseFirst ? response : released.then(() => response);
                }),
            );

          if (responseFirst && url.searchParams.get("live") === "long-poll")
            return nativeFetch(input, options).then((response) =>
              response.headers.get("stream-next-offset") === currentOffset
                ? response
                : released.then(() => response),
            );

          return nativeFetch(input, options);
        });

        yield* Effect.gen(function* () {
          const page = yield* mount();
          yield* until("workspace loaded", () => current(page) !== undefined);
          currentOffset = current(page)?.offsets[stream];
          const intent = Intent.CreateIssue({ projectId: "proj_streamsy", title });
          page.root.send(
            Message.CompletedGenerateStamp({ intent, stamp: { ...stamp(), entropy } }),
          );
          yield* until("received response and pending overlay", () => {
            const result = current(page);

            return (
              receipt !== undefined &&
              result?.pending === true &&
              Array.some(result.rows.visibleIssues, (row) => row.id === id) &&
              (responseFirst || Offset.compare(result.offsets[stream], receipt.token.offset) >= 0)
            );
          });

          const written = receipt!;
          expect(written.token).toEqual({ stream, offset: written.awaitOffset });

          if (responseFirst) {
            expect(
              Offset.compare(current(page)!.offsets[stream], written.token.offset),
            ).toBeLessThan(0);
          } else {
            // Advance past the token while the mutation still awaits its response.
            const newer = yield* write("POST", "projects", { name: "Beyond the token" });
            expect(Offset.compare(newer.token.offset, written.token.offset)).toBeGreaterThan(0);
            yield* until("replica passed the token", () => {
              const result = current(page);

              return (
                result?.pending === true &&
                Offset.compare(result.offsets[stream], written.token.offset) > 0
              );
            });
          }

          expect(page.root.all(withClasses("issue-row", "pending")).length).toBeGreaterThan(0);
          yield* Deferred.succeed(gate, undefined);
          yield* until(
            "confirmed token",
            () =>
              current(page)?.pending === false &&
              Offset.compare(current(page)!.offsets[stream], written.token.offset) >= 0,
          );
          expect(
            Array.filter(current(page)!.rows.visibleIssues, (row) => row.id === id),
          ).toHaveLength(1);
          expect(page.root.all(withClasses("issue-row", "pending"))).toHaveLength(0);
        }).pipe(Effect.ensuring(Deferred.succeed(gate, undefined)));
      }),
    ),
);

test("the mounted page shows Offline until the long poll recovers", () =>
  run(
    Effect.gen(function* () {
      let available = true;
      vi.stubGlobal("fetch", (input: RequestInfo | URL, options?: RequestInit) => {
        const url = requestUrl(input);

        return nativeFetch(input, options).then((response) =>
          !available && url.searchParams.get("live") === "long-poll"
            ? new Response(null, { status: 503 })
            : response,
        );
      });
      const page = yield* mount();
      yield* until("workspace loaded", () => current(page) !== undefined);
      available = false;
      yield* write("POST", "issues", { projectId: "proj_streamsy", title: "After reconnect" });
      yield* until("offline badge", () => page.root.text().includes("Offline"));
      expect(page.root.text()).toContain("Streamsy Demo");
      available = true;
      yield* until(
        "online badge cleared",
        () => !page.root.text().includes("Offline") && page.root.text().includes("After reconnect"),
      );
    }),
  ));
