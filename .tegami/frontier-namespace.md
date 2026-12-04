---
packages:
  "group:streamsy": minor
---

## The frontier exports move to a `Frontier` namespace

**Breaking change:** the frontier members of `Streamsy` move to a new top-level `Frontier` namespace of `@streamsy/core`, without the repeated word. `Streamsy` keeps the stream declarations, `group`, `Wildcard` and the class types. There are no aliases, so each old name is a compile error with one fix.

| 0.18.0                                | Now                                |
| ------------------------------------- | ---------------------------------- |
| `Streamsy.frontierStream`             | `Frontier.stream`                  |
| `Streamsy.followFrontier`             | `Frontier.follow`                  |
| `Streamsy.awaitFrontier`              | `Frontier.await`                   |
| `Streamsy.frontierActions`            | `Frontier.actions`                 |
| `Streamsy.FrontierMessage`            | `Frontier.Message`                 |
| `Streamsy.frontierStreamCollections`  | `Frontier.collections`             |
| `Streamsy.FrontierStreamCollections`  | `Frontier.Collections`             |
| `Streamsy.FrontierStreamOptions`      | `Frontier.StreamOptions`           |
| `Streamsy.FrontierEvent`              | `Frontier.Event`                   |
| `Streamsy.FrontierItem`               | `Frontier.Item`                    |
| `Streamsy.FrontierBatch`              | `Frontier.Batch`                   |
| `Streamsy.FollowFrontierOptions`      | `Frontier.FollowOptions`           |
| `Streamsy.AwaitFrontierOptions`       | `Frontier.AwaitOptions`            |
| `Streamsy.FrontierActions`            | `Frontier.Actions`                 |
| `Streamsy.FrontierActionsOptions`     | `Frontier.ActionsOptions`          |
| `Streamsy.Frontier` (row schema/type) | `Frontier.Row`                     |
| `Streamsy.frontier` (collection spec) | `Frontier.collection`              |
| `Streamsy.Token`, `Streamsy.token`    | `Frontier.Token`, `Frontier.token` |

Import the namespace next to `Streamsy`:

```ts
import { Frontier, Streamsy } from "@streamsy/core";

class Wake extends Frontier.stream<Wake>()("App/Wake", "wake") {}

class Notes extends Streamsy.state<Notes>()("App/Notes", "notes", {
  collections: { note: { schema: Note, key: "id" }, frontier: Frontier.collection },
}) {}
```

A file that declares its own `Frontier` class must rename it or import the namespace under another name. The `frontier` option of projections and views, `Projection.frontier` and the other APIs that use the word do not change. `Sync.Token` and `Sync.token` still re-export the token.

See [Frontier](https://streamsy.dev/docs/reference/core/frontier).
