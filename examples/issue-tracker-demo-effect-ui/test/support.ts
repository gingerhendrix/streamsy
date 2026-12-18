import { Clipboard } from "@effect/platform-browser";
import { BunCrypto } from "@effect/platform-bun";
import { Locator } from "effect/ui/testing";
import { Offset } from "@streamsy/core";
import { Array, Effect, Layer, Record } from "effect";
import { KeyValueStore } from "effect/persistence";
import { PageLocation } from "../src/services.ts";
import { issueStatuses } from "@streamsy/issue-tracker-demo-contract/state-schema";
import {
  applyChanges,
  emptyRows,
  issueCountByProject,
  statusCounts,
  workspaceView,
} from "./selectors.ts";
import type {
  Comment,
  Issue,
  Project,
  StateEvent,
} from "@streamsy/issue-tracker-demo-contract/types";
import type { Sync } from "@streamsy/sync";
import { Workspaces, type WorkspaceResult } from "../src/workspace-views.ts";
import type { Stamp } from "../src/domain/intent.ts";

export const project: Project = {
  id: "proj_demo",
  name: "Demo",
  description: "",
  createdAt: "2026-10-25T10:00:00.000Z",
};

export const issue = (id: string, fields: Partial<Issue> = {}): Issue => ({
  id,
  projectId: project.id,
  title: `Issue ${id}`,
  status: "open",
  createdAt: "2026-10-25T10:00:00.000Z",
  updatedAt: "2026-10-25T10:00:00.000Z",
  ...fields,
});

export const comment = (id: string, issueId: string, createdAt: string): Comment => ({
  id,
  issueId,
  author: "anonymous",
  body: `Comment ${id}`,
  createdAt,
});

/** An upsert change as the State stream serves it. */
export const upsertProject = (value: Project, txid?: string): StateEvent => ({
  type: "project",
  key: value.id,
  value,
  headers: txid === undefined ? { operation: "upsert" } : { operation: "upsert", txid },
});

export const upsertIssue = (value: Issue, txid?: string): StateEvent => ({
  type: "issue",
  key: value.id,
  value,
  headers: txid === undefined ? { operation: "upsert" } : { operation: "upsert", txid },
});

export const upsertComment = (value: Comment, txid?: string): StateEvent => ({
  type: "comment",
  key: value.id,
  value,
  headers: txid === undefined ? { operation: "upsert" } : { operation: "upsert", txid },
});

export const stamp = (): Stamp => ({
  entropy: "abcdef12-0000-4000-8000-000000000000",
  at: "2026-10-25T12:00:00.000Z",
});

/** The offset that the seeded rows reflect. */
const seedOffset = Offset.make("0000000000000001_0000000000000000");

export const writeOffset = Offset.make("0000000000000002_0000000000000000");

/** Simulated query result built from a set of State changes. */
export const workspaceResult = (
  changes: ReadonlyArray<StateEvent>,
  pending = false,
  offset = seedOffset,
): WorkspaceResult => {
  const rows = applyChanges(emptyRows, changes);
  const workspace = workspaceView(rows);
  const byProject = Array.groupBy(workspace.issues, ({ projectId }) => projectId);

  return {
    pending,
    offsets: { [Workspaces.address(props).id]: offset },
    rows: {
      projects: workspace.projects,
      visibleIssues: Array.flatMap(workspace.issues, (row) => {
        const owner = rows.projects[row.projectId];

        return owner === undefined ? [] : [{ ...row, project: owner }];
      }),
      comments: workspace.comments,
      issueCountByProject: Array.map(
        Record.toEntries(issueCountByProject(workspace)),
        ([projectId, count]) => ({ projectId, count }),
      ),
      commentCountByIssue: Array.map(
        Record.toEntries(Array.groupBy(workspace.comments, ({ issueId }) => issueId)),
        ([issueId, comments]) => ({ issueId, count: comments.length }),
      ),
      statusCounts: Array.flatMap(Record.toEntries(byProject), ([projectId, issues]) => {
        const counts = statusCounts(issues);

        return Array.flatMap(issueStatuses, (status) =>
          counts[status] === 0 ? [] : [{ projectId, status, count: counts[status] }],
        );
      }),
    },
  };
};

export const status = (online = true): Sync.Status => ({
  online,
  streams: [],
  pending: [],
  lastFailure: undefined,
});

/** The page's props for the demo workspace. */
export const props = { workspaceId: "main", initialDisplayName: "Ada" };

/** Elements that carry every class in `names`, like a CSS `.a.b` selector. */
export const withClasses = (...names: ReadonlyArray<string>): Locator.Locator =>
  Locator.make(
    Array.join(
      Array.map(names, (name) => `.${name}`),
      "",
    ),
    (root) =>
      Array.filter(Locator.elements(root), (node) => {
        const classes = new Set((node.attrs?.["class"] ?? "").split(/\s+/));

        return Array.every(names, (name) => classes.has(name));
      }),
  );

/** The `index`th element `locator` finds, in document order. */
export const nth = (locator: Locator.Locator, index: number): Locator.Locator =>
  Locator.make(`${locator.description} #${index}`, (root) =>
    Array.take(Array.drop(locator.all(root), index), 1),
  );

/** Platform services for the page on TestHost. */
export const platformTest = Layer.mergeAll(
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
