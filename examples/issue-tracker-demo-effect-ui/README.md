# Issue tracker with Effect UI and Views

This example runs the issue tracker UI in [Effect UI](https://github.com/Effect-TS/ui) (`@effect/ui`) and maintains its derived rows and counts with a browser-local `View.live` circuit. It is a port of [`issue-tracker-demo-foldkit-views`](../issue-tracker-demo-foldkit-views). The server, the wire contract ([`@streamsy/issue-tracker-demo-contract`](../issue-tracker-demo-contract)) and the stylesheet do not change.

`@effect/ui` is not on npm yet. `package.json` pins a pkg.pr.new snapshot at commit `87a704b`.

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

## How the page reads

The server exposes one State stream per workspace at `/streams/workspace/:workspaceId`. The page is one component, `IssueTrackerPage`, with two Subscriptions:

- `workspace`, keyed on the `workspaceId` prop, opens one `View.live` reader and sends a `ReceivedViews` message for each snapshot. A different workspace closes the old reader before the new one starts. The page shows the tracker once a snapshot has `caughtUp` set.
- `connection` reports when the stream reader stops or starts reaching the server, for the "Offline" badge.

Both read services, not globals. `RemoteStreams` for `Workspaces` and the `Connection` that its fetch feeds are one Layer, `layerRemote` in `src/services.ts`. The page provides it with `Component.provide`, so the reader lives as long as the page. The Foldkit page built its `RemoteStreams` layer inside the Subscription instead.

Each snapshot carries the project totals, status counts, rows and workspace offset together, and the Model keeps the latest one. Effect UI's own guidance keeps fetched data out of the Model and in a `Query`. A snapshot is pushed, not fetched, and `update` compares its offset with each write's `awaitOffset`, so here it stays in the Model. Pending writes overlay those committed rows until the workspace offset reaches the write response's `awaitOffset`. If the snapshot arrives first, the response confirms the write against the offset already in the Model.

## How it differs from the Foldkit page

| File                  | Role                                                                                        |
| --------------------- | ------------------------------------------------------------------------------------------- |
| `src/page.ts`         | The component: `init`, `update`, Subscriptions, head, and the Layers it provides            |
| `src/model.ts`        | Props (`workspaceId`, `initialDisplayName`) and the Model                                   |
| `src/message.ts`      | Every message. Commands with nothing to report end in `Component.noop` and have no message  |
| `src/command.ts`      | Each Command that reaches a service is a `Command.Service` with its own Layer               |
| `src/subscription.ts` | The `workspace` and `connection` Streams                                                    |
| `src/services.ts`     | `trackedFetch`, `Connection`, `layerRemote`, `layerBrowser` and `PageLocation`              |
| `src/domain/`         | Pure code: intents, pending writes, the overlay, workspace links                            |
| `src/view/`           | View functions with the base app's markup and class names                                   |
| `src/main.ts`         | Reads `?w=` and the saved name, mounts the page with `BrowserHost` and the browser services |

The workspace is a prop read from `?w=` once per page load, and creating a workspace is still a full navigation. The saved display name is a seed prop, read in `init`.

## Tests

`bun run test:unit` runs every test, including the smoke test.

| File                      | Kind  | What it checks                                                                     |
| ------------------------- | ----- | ---------------------------------------------------------------------------------- |
| `test/page.story.test.ts` | Story | `update`: loading, failures, optimistic writes, rename, display name               |
| `test/page.scene.test.ts` | Scene | The view: pending rows, rollback notice, Offline badge, filter chips               |
| `test/page.play.test.ts`  | Play  | The mounted page with real Commands, the base API in process and a memory host     |
| `test/remote.test.ts`     | Smoke | The page's Subscription Stream and `SendWrite` against a base-server child process |
| `test/command.test.ts`    | Unit  | `SendWrite` against a fake server                                                  |

Run `bun run smoke:issue-tracker-effect-ui` from the repository root to check replay, live writes, failure display, and cancellation against a base-server child process.
