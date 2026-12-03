---
subject: Stream declarations and handles
packages:
  "group:streamsy": minor
---

## Declare singleton streams without `params` and bind with `singleton`

A stream whose template has no `:name` (such as `"notes"`) is now a **singleton stream** naming one stream. Singleton streams, and any projection, State table, View circuit or `View.live` declaration without params, can omit `params`. Passing `params: {}` remains legal, and templates with `:name` still require `params`.

`Streamsy.bytes` and `Streamsy.frontierStream` need no options argument for a singleton declaration, such as `Streamsy.bytes<Avatar>()("App/Avatar", "avatar")`. `Serve.mount` in `@streamsy/serve` mounts singleton stream classes at a path without params, and `@streamsy/sync` transactions bind singleton State streams with `tx.at(Workspace)`.

**Breaking change:** A declaration without params now exposes a cached `singleton` property in place of `at({})`, with no `at` or `resolve` on its type. Declarations with params keep `at(params)` and `resolve(params)` and have no `singleton`. Calling the wrong member fails at compile time.

**Breaking change:** `Projection.retire` and `View.local` definition `open` take no params argument for a declaration without params: `Projection.retire(declaration, { generation })` and `definition.open(host, { seed })`. Passing `{}` no longer compiles.

**Breaking change:** A stream template must be a string literal. `Streamsy.json`, `Streamsy.state`, `Streamsy.bytes`, `Streamsy.frontierStream` and the `StreamRoute` constructors reject a template typed as `string`, because the compiler reads the template to choose `singleton` or `at` and to check `params`.

Write the template inline or declare it `as const`, or use `Streamsy.custom` for a stream id known only at run time. Unions of literals and template literals with a hole, such as `` `results/g/${generation}` ``, still compile.

| Kind                          | Before                                                                 | After                                                      |
| ----------------------------- | ---------------------------------------------------------------------- | ---------------------------------------------------------- |
| Declaration                   | `Streamsy.json<Notes>()("App/Notes", "notes", { params: {}, schema })` | `Streamsy.json<Notes>()("App/Notes", "notes", { schema })` |
| Bytes or frontier declaration | `Streamsy.bytes<Avatar>()("App/Avatar", "avatar", { params: {} })`     | `Streamsy.bytes<Avatar>()("App/Avatar", "avatar")`         |
| Projection, State table, view | `Projection.fold({ id, params: {}, ... })`                             | `Projection.fold({ id, ... })`                             |
| Stream class address          | `Notes.at({})`                                                         | `Notes.singleton`                                          |
| Projection declaration        | `orderTotals.at({})`                                                   | `orderTotals.singleton`                                    |
| State table                   | `AgentsTable.at({}).sync()`                                            | `AgentsTable.singleton.sync()`                             |
| View circuit                  | `dayRows.at({})`                                                       | `dayRows.singleton`                                        |
| `@streamsy/sync` transaction  | `tx.at(Workspace, {})`                                                 | `tx.at(Workspace)`                                         |
| Retire a generation           | `Projection.retire(orderTotals, {}, { generation: 1 })`                | `Projection.retire(orderTotals, { generation: 1 })`        |
| `View.local` definition       | `definition.open(host, {}, { seed })`                                  | `definition.open(host, { seed })`                          |
| Template variable             | `const id: string = "pg/main"`                                         | `const id = "pg/main"`                                     |
| Built template                | `` const id = `pg/${name}` ``                                          | ``const id = `pg/${name}` as const``                       |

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

See [Singleton streams](https://streamsy.dev/docs/streams/declare#singleton-streams).

## Use `StreamHandle` and `StreamFamily` instead of params-first stream methods

**Breaking change:** Every stream operation is now a method on `Streamsy.StreamHandle`, which names one stream, and no method takes a params argument. A singleton stream's service is its `StreamHandle`, and a parameterized stream's service is a `Streamsy.StreamFamily` whose `at(params)` returns a `Streamsy.ForkableStreamHandle`. `Streamsy.Api` and all params-first methods are removed with no alias.

`service.at(params)` never throws. When params cannot form a stream id, each method on the handle fails with `InvalidStreamParams`. Every handle also exposes `address`, an `Effect` of the stream address that fails the same way for parameterized handles.

`fork(source, options?)` exists only on a handle returned by `at(params)`, where `source` is the params of another stream of the same class. Singleton handles have no `fork`.

**Breaking change:** `Streamsy.followFrontier` and `Streamsy.awaitFrontier` now take a handle instead of a class and params, so yield the stream service first. Calling `awaitFrontier` on a stream without exactly one frontier collection now dies with `RangeError` inside the Effect instead of throwing at the call site.

| Before                                                     | After                                                                                              |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `notes.append({}, items)`, `notes.read({})`                | `notes.append(items)`, `notes.read()`                                                              |
| `journal.append({ user }, items)`                          | `journal.at({ user }).append(items)`                                                               |
| `journal.fork({ user: "b" }, { user: "a" }, options)`      | `journal.at({ user: "b" }).fork({ user: "a" }, options)`                                           |
| `Streamsy.Api<P, A>`                                       | `Streamsy.StreamFamily<P, A>`, or `Streamsy.StreamHandle<A, E>` for one stream                     |
| `service.route`                                            | The class: `Journal.template`, `Journal.match(id)`                                                 |
| `Streamsy.followFrontier(UserFrontier, { user }, options)` | `Streamsy.followFrontier(frontiers.at({ user }), options)`, with `frontiers = yield* UserFrontier` |
| `Streamsy.awaitFrontier(Accepted, { id }, target)`         | `Streamsy.awaitFrontier(accepted.at({ id }), target)`                                              |

```ts
import { Effect } from "effect";

// Before
const program = Effect.gen(function* () {
  const journal = yield* Journal;
  yield* journal.create({ user });
  yield* journal.append({ user }, [entry]);
});

// After
const program = Effect.gen(function* () {
  const mine = (yield* Journal).at({ user });
  yield* mine.create();
  yield* mine.append([entry]);
});
```

Test fakes that spread a service to override a method now override `at(params)` for a parameterized stream or the handle method for a singleton stream. A `ts-morph` codemod exists for migrating downstream call sites from the types (`singleton`, `x.at(params).method(...rest)` and singleton `x.method(...rest)`). Removing `params: {}` is optional.

See [Stream handles](https://streamsy.dev/docs/streams/declare#stream-handles), [`Streamsy.StreamHandle`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamhandle) and [`Streamsy.StreamFamily`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamfamily).

## Open `View.live` readers with `open` and type them with `LiveReaders`

**Breaking change:** A `View.live` declaration now opens its reader with `open`, with or without params: `yield* shop.open({ shopId })` instead of `yield* shop.at({ shopId })`, and `yield* reader.open()` when the views have no params. It has no `at` or `singleton`. Each `open` call starts a scoped reader with its own follower, while circuits and other declarations keep `at` and `singleton`.

`@streamsy/views` exports `LiveReaders<C, V>`, the return type of `View.live`. Use it to annotate a function parameter or service field that holds the declaration and calls `open`.

```ts
import type { LiveReaders } from "@streamsy/views";

// Before
const reader = yield * shop.at({ shopId });
const globalReader = yield * globalViews.at({});

// After
const reader = yield * shop.open({ shopId });
const globalReader = yield * globalViews.open();
```

See [`View.live`](https://streamsy.dev/docs/reference/views#viewlive).
