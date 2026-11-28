import { ZERO_OFFSET } from "@streamsy/core";
import { Array, Effect, Record, Stream, Struct } from "effect";
import { Message } from "./message.ts";
import { Connection } from "./services.ts";
import { Workspaces, workspaceViews } from "./workspace-views.ts";

// The page's two Subscriptions. Their sources are services, `Workspaces` and
// `Connection`, which `page.ts` provides as Layers. The Foldkit page built
// its `RemoteStreams` layer inside the Stream instead.

const byId = <A extends { readonly id: string }>(rows: ReadonlyArray<A>) =>
  Record.fromEntries(Array.map(rows, (row) => [row.id, row] as const));

/**
 * One `View.live` reader for a workspace. The Subscription's scope owns the
 * reader, so a new workspace or an unmount closes it. A read failure, or the
 * end of the stream, is the last message.
 */
export const workspaceMessages = (workspaceId: string) =>
  Stream.unwrap(
    Effect.map(workspaceViews.at({ workspaceId }), (live) =>
      live.snapshots.pipe(
        Stream.map(({ rows, offsets, caughtUp }) =>
          Message.ReceivedViews({
            caughtUp,
            offset: offsets[Workspaces.key] ?? ZERO_OFFSET,
            rows: {
              projects: byId(rows.projects),
              issues: byId(
                Array.map(rows.visibleIssues, (issue) => Struct.omit(issue, ["project"])),
              ),
              comments: byId(rows.commentsOn),
            },
            counts: {
              issueCountByProject: Record.fromEntries(
                Array.map(rows.issueCountByProject, ({ projectId, count }) => [projectId, count]),
              ),
              statusCounts: rows.statusCounts,
            },
          }),
        ),
      ),
    ),
  ).pipe(
    Stream.concat(
      Stream.succeed(Message.FailedReadWorkspace({ error: "The workspace stream closed" })),
    ),
    Stream.catch((error) => Stream.succeed(Message.FailedReadWorkspace({ error: error.message }))),
  );

/** Each change in whether the reader reaches the server. */
export const connectionMessages = Stream.unwrap(
  Connection.use(({ changes }) => Effect.succeed(changes)),
).pipe(Stream.map((isOnline) => Message.ChangedConnection({ isOnline })));
