# Issue tracker with Effect UI and Views

This example uses Effect UI and the experimental `@streamsy/sync/effect-ui` adapter. It shares the base issue tracker API and stylesheet. The workspace lives in a durable State stream, and `Live` maintains the page's local Views and optimistic writes.

The example imports Effect UI from `effect/ui`, which ships in `effect` 4.2 and later.

## Run it

From the repository root, install the workspaces and build the Streamsy packages.

```sh
bun install
bun run build
```

From this example directory, start each command in its own terminal.

```sh
bun run dev:api
bun run dev
```

Open http://localhost:1338. Vite proxies `/api` and `/streams` to the base server on port 1339. Set `PORT` when running the base server directly and `ISSUE_TRACKER_API` before starting Vite to use a different API port. Set `ISSUE_TRACKER_DB` to a SQLite file on the API process to keep workspaces across API restarts.

`bun run build` writes the page to `dist/`. `bun run preview` serves `dist/` on port 1338 with the same proxy.

Every variant must pass the base app's [Try it by hand](../issue-tracker-demo/README.md#try-it-by-hand) script.

## How the page syncs

`Workspace` is a `Live.Query` over the project, issue and comment collections. One result holds the rows and their derived views. The query cache holds the workspace result. The page Model holds form state, selection, notices and the last confirmed counts for the pending display.

The page supplies its engine and the query registry with `Component.provide`, over `RemoteStreams` using long polling. `Live.Status.online` drives the Offline badge. A temporary read failure keeps the current rows visible while the follower retries.

Each write is a `Live.Mutation`. The optimistic function changes keyed rows in the local replica. Its HTTP handler reads the server's confirmation token, which names the workspace stream and the append offset. The write settles once the replica reaches that offset, regardless of whether the HTTP response or the stream update arrives first. Pending state applies to the workspace result, so issue and comment rows fade together until it confirms. During that interval the counters show their last confirmed values.

| File                                | Role                                                                   |
| ----------------------------------- | ---------------------------------------------------------------------- |
| `src/page.ts`                       | The component, its query declarations, and the Layers it provides      |
| `src/workspace-views.ts`            | The State declaration and the workspace Live query                     |
| `src/live-mutations.ts`             | Keyed optimistic updates, API writes, and token decoding               |
| `src/model.ts` and `src/message.ts` | UI state and messages                                                  |
| `src/command.ts`                    | Stamp generation, browser actions, and notice timers                   |
| `src/services.ts`                   | Long-poll transport and browser navigation                             |
| `src/main.ts`                       | Loads `?w=` and the saved display name, then mounts with `BrowserHost` |

## Tests

`bun run test:unit` runs Story, Scene and Play tests plus the remote smoke suite. Play exercises the real base API over an in-process memory store. Run `bun run smoke:issue-tracker-effect-ui` from the repository root to check long-poll replay, both confirmation orders, offline recovery, terminal failures, and cancellation against a base-server child process.
