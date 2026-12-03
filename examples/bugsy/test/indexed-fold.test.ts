import { BunServices } from "@effect/platform-bun";
import { layer as testLayer } from "@effect/vitest";
import { FetchHttpClient } from "effect/http";
import { Layer } from "effect";

import * as Addresses from "./support/addresses.ts";
import { expect } from "vitest";
import { Projection } from "@streamsy/projection";
import { Array, Effect, Option, Order, Schema } from "effect";
import { initialWorkspace, type WorkspaceState } from "../domain/outputs.ts";
import { applicationLayer, createInputs, sqliteStorage } from "../server/host.ts";
import { tracker, Board, LabelCounts } from "../server/outputs.ts";
import { Events, LabelEvents, Labels, Projects, Users } from "../server/streams.ts";

const cards = (state: WorkspaceState) =>
  Array.map(state.issues, (issue) => ({
    ...issue,
    labelIds: Array.sort(
      Array.map(
        Array.filter(state.memberships, (row) => row.issueId === issue.issueId && row.attached),
        (row) => row.labelId,
      ),
      Order.String,
    ),
    projectName:
      Option.getOrUndefined(
        Array.findFirst(state.projects, (row) => row.projectId === issue.projectId),
      )?.name ?? null,
    assigneeName:
      Option.getOrUndefined(Array.findFirst(state.users, (row) => row.userId === issue.assigneeId))
        ?.name ?? null,
  }));

const counts = (state: WorkspaceState) =>
  Array.map(state.labels, (label) => ({
    workspaceId: state.workspaceId,
    labelId: label.labelId,
    name: label.name,
    count: Array.filter(
      state.memberships,
      (row) =>
        row.labelId === label.labelId &&
        row.attached &&
        Array.some(state.issues, (issue) => issue.issueId === row.issueId),
    ).length,
  }));

testLayer(Layer.mergeAll(BunServices.layer, FetchHttpClient.layer), { excludeTestServices: true })(
  (it) => {
    // Pre-index full-scan builders are an oracle for wire payloads and ordering.

    const at = "2026-09-23T10:00:00Z";

    const common = { workspaceId: "live", occurredAt: at };

    const user = { workspaceId: "live", userId: "ada", name: "Ada", updatedAt: at };

    const project = {
      workspaceId: "live",
      projectId: "p1",
      key: "p1",
      name: "Project",
      updatedAt: at,
    };

    const label = {
      workspaceId: "live",
      labelId: "bug",
      name: "Bug",
      color: "#123456",
      updatedAt: at,
    };

    it.effect(
      "indexed touched-key output matches full scans byte for byte across catalog and membership changes",
      () =>
        Effect.gen(function* () {
          const runtime = yield* Layer.build(applicationLayer(sqliteStorage(":memory:")));

          yield* Effect.gen(function* () {
            yield* createInputs("live");

            const phases = [
              Effect.gen(function* () {
                yield* (yield* Labels)
                  .at({ workspaceId: "live" })
                  .append([
                    { type: "label", key: "bug", value: label, headers: { operation: "upsert" } },
                  ]);
                yield* (yield* LabelEvents).at({ workspaceId: "live" }).append([
                  {
                    ...common,
                    type: "LabelAttached",
                    eventId: "l1",
                    issueId: "i1",
                    labelId: "bug",
                    membershipId: "i1.bug",
                    sequence: 1,
                  },
                ]);
              }),
              (yield* Events).at({ workspaceId: "live" }).append([
                {
                  ...common,
                  type: "IssueCreated",
                  eventId: "e1",
                  issueId: "i1",
                  projectId: "p1",
                  title: "One",
                  status: "todo",
                  sequence: 1,
                },
                {
                  ...common,
                  type: "IssueCreated",
                  eventId: "e2",
                  issueId: "i2",
                  projectId: "p1",
                  title: "Two",
                  status: "todo",
                  sequence: 2,
                },
              ]),
              Effect.gen(function* () {
                yield* (yield* Projects).at({ workspaceId: "live" }).append([
                  {
                    type: "project",
                    key: "p1",
                    value: project,
                    headers: { operation: "upsert" },
                  },
                ]);
                yield* (yield* Users)
                  .at({ workspaceId: "live" })
                  .append([
                    { type: "user", key: "ada", value: user, headers: { operation: "upsert" } },
                  ]);
                yield* (yield* Events).at({ workspaceId: "live" }).append([
                  {
                    ...common,
                    type: "IssueAssigned",
                    eventId: "e3",
                    issueId: "i2",
                    assigneeId: "ada",
                    status: "todo",
                    sequence: 3,
                  },
                ]);
              }),
              Effect.gen(function* () {
                yield* (yield* Users).at({ workspaceId: "live" }).append([
                  {
                    type: "user",
                    key: "ada",
                    value: { ...user, name: "Augusta" },
                    headers: { operation: "upsert" },
                  },
                ]);
                yield* (yield* Projects).at({ workspaceId: "live" }).append([
                  {
                    type: "project",
                    key: "p1",
                    value: { ...project, name: "Renamed" },
                    headers: { operation: "upsert" },
                  },
                ]);
                yield* (yield* LabelEvents).at({ workspaceId: "live" }).append([
                  {
                    ...common,
                    type: "LabelDetached",
                    eventId: "l2",
                    issueId: "i1",
                    labelId: "bug",
                    membershipId: "i1.bug",
                    sequence: 2,
                  },
                  {
                    ...common,
                    type: "LabelAttached",
                    eventId: "stale",
                    issueId: "i1",
                    labelId: "bug",
                    membershipId: "i1.bug",
                    sequence: 1,
                  },
                ]);
              }),
              (yield* Labels).at({ workspaceId: "live" }).append([
                { type: "label", key: "bug", headers: { operation: "delete" } },
                {
                  type: "label",
                  key: "bug",
                  value: { ...label, name: "Readded" },
                  headers: { operation: "upsert" },
                },
              ]),
              Effect.gen(function* () {
                yield* (yield* Labels)
                  .at({ workspaceId: "live" })
                  .append([{ type: "label", key: "bug", headers: { operation: "delete" } }]);
                yield* (yield* Projects)
                  .at({ workspaceId: "live" })
                  .append([{ type: "project", key: "p1", headers: { operation: "delete" } }]);
                yield* (yield* Users)
                  .at({ workspaceId: "live" })
                  .append([{ type: "user", key: "ada", headers: { operation: "delete" } }]);
              }),
            ];

            const boardRef = Board.address({ workspaceId: "live" });
            const countsRef = LabelCounts.address({ workspaceId: "live" });
            const expectedBoard: Array<string | Uint8Array> = [];
            const expectedCounts: Array<string | Uint8Array> = [];
            let previous = initialWorkspace("live");

            for (const phase of phases) {
              yield* phase;
              yield* Projection.run(tracker.at({ workspaceId: "live" }));

              const next = yield* Projection.saved(tracker.at({ workspaceId: "live" })).pipe(
                Effect.map(({ state }) => state),
              );

              const oldCards = new Map(
                Array.map(cards(previous), (row) => [row.issueId, row] as const),
              );

              const oldCounts = new Map(
                Array.map(counts(previous), (row) => [row.labelId, row] as const),
              );

              for (const row of cards(next)) {
                if (
                  (yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(row)) !==
                  (oldCards.has(row.issueId)
                    ? yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(
                        oldCards.get(row.issueId),
                      )
                    : undefined)
                )
                  expectedBoard.push(
                    yield* Schema.encodeEffect(boardRef.codec)({
                      type: "board",
                      key: row.issueId,
                      value: row,
                      headers: { operation: "upsert" },
                    }),
                  );
              }

              for (const row of counts(next)) {
                if (
                  (yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(row)) !==
                  (oldCounts.has(row.labelId)
                    ? yield* Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown))(
                        oldCounts.get(row.labelId),
                      )
                    : undefined)
                )
                  expectedCounts.push(
                    yield* Schema.encodeEffect(countsRef.codec)({
                      type: "labelCounts",
                      key: row.labelId,
                      value: row,
                      headers: { operation: "upsert" },
                    }),
                  );
              }

              for (const row of previous.labels) {
                if (!Array.some(next.labels, (candidate) => candidate.labelId === row.labelId))
                  expectedCounts.push(
                    yield* Schema.encodeEffect(countsRef.codec)({
                      type: "labelCounts",
                      key: row.labelId,
                      headers: { operation: "delete" },
                    }),
                  );
              }

              // Before the first issue, board is correctly absent; label counts already exist.
              if (expectedBoard.length > 0) {
                const actual = yield* Addresses.readOutput(Board, "live");
                expect(
                  Array.map(actual, (item) => Schema.encodeSync(boardRef.codec)(item)),
                ).toEqual(expectedBoard);
              }

              const actual = yield* Addresses.readOutput(LabelCounts, "live");
              expect(Array.map(actual, (item) => Schema.encodeSync(countsRef.codec)(item))).toEqual(
                expectedCounts,
              );
              previous = next;
            }
          }).pipe(Effect.provideContext(runtime));
        }),
    );
  },
);
