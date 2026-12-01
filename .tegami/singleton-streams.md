---
packages:
  "group:streamsy": minor
---

## Singleton streams omit `params` and bind with `singleton`

A stream whose template has no `:name`, such as `"notes"`, is now a **singleton stream**: its class names exactly one stream. A singleton stream, and every projection, State table, View circuit and `View.live` reader without params, omits `params`. `params: {}` stays legal. A template with a `:name` still requires `params`.

`Streamsy.bytes` and `Streamsy.frontierStream` have no other required option, so a singleton declaration of either needs no options argument: `Streamsy.bytes<Avatar>()("App/Avatar", "avatar")`.

**Breaking change:** `Projection.retire` and the `open` of a `View.local` definition take no params argument for a declaration without params: `Projection.retire(declaration, { generation })` and `definition.open(host, { seed })`. Passing `{}` no longer compiles.

**Breaking change:** a declaration without params has a `singleton` property in place of `at({})`, and no `at` or `resolve`. A declaration with params keeps `at(params)` and `resolve(params)` and has no `singleton`. The compiler reports either mistake. `singleton` is cached: every read returns the same object, where `at({})` built a new one on each call.

| Kind                          | Before                                                                 | After                                                      |
| ----------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------- |
| Declaration                   | `Streamsy.json<Notes>()("App/Notes", "notes", { params: {}, schema })` | `Streamsy.json<Notes>()("App/Notes", "notes", { schema })` |
| Bytes or frontier declaration | `Streamsy.bytes<Avatar>()("App/Avatar", "avatar", { params: {} })`     | `Streamsy.bytes<Avatar>()("App/Avatar", "avatar")`         |
| Projection, State table, view | `Projection.fold({ id, params: {}, ... })`                             | `Projection.fold({ id, ... })`                             |
| Stream class address          | `Notes.at({})`                                                         | `Notes.singleton`                                          |
| Projection declaration        | `orderTotals.at({})`                                                   | `orderTotals.singleton`                                    |
| State table                   | `AgentsTable.at({}).sync()`                                            | `AgentsTable.singleton.sync()`                             |
| View circuit                  | `dayRows.at({})`                                                       | `dayRows.singleton`                                        |
| `View.live` reader            | `yield* reader.at({})`                                                 | `yield* reader.singleton`                                  |
| `@streamsy/sync` transaction  | `tx.at(Workspace, {})`                                                 | `tx.at(Workspace)`                                         |
| Retire a generation           | `Projection.retire(orderTotals, {}, { generation: 1 })`                | `Projection.retire(orderTotals, { generation: 1 })`        |
| `View.local` definition       | `definition.open(host, {}, { seed })`                                  | `definition.open(host, { seed })`                          |

```ts
import { Streamsy } from "@streamsy/core";
import { Projection, StateTable } from "@streamsy/projection";

// Before
class Agents extends Streamsy.state<Agents>()("App/Agents", "agents", {
  params: {},
  collections: { agent: { schema: Agent, key: "id" } },
}) {}
const AgentsTable = StateTable.define(Agents);
const run = Projection.run(AgentsTable.at({}));

// After
class Agents extends Streamsy.state<Agents>()("App/Agents", "agents", {
  collections: { agent: { schema: Agent, key: "id" } },
}) {}
const AgentsTable = StateTable.define(Agents);
const run = Projection.run(AgentsTable.singleton);
```

A `ts-morph` codemod that rewrites these call sites from the types exists for migrating downstream code. Removing `params: {}` is optional, because it stays legal.

See [Singleton streams](https://streamsy.dev/docs/streams/declare#singleton-streams).
