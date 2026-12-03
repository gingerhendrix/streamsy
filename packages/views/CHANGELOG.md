## @streamsy/views@0.17.0

### Effect 4.2

#### Require Effect 4.2.0 and import Effect UI from `effect/ui`

**Breaking change:** Streamsy now requires `effect` and any `@effect/*` peer dependencies at `^4.2.0`. Upgrade the Effect packages together.

**Breaking change:** `@streamsy/sync/effect-ui` and `@streamsy/sync/effect-ui/testing` now import Effect UI from `effect/ui`, which ships in `effect` 4.2. `@streamsy/sync` no longer has an optional `@effect/ui` peer.

Remove any `pkg.pr.new` `@effect/ui` snapshot from your project. Change your `@effect/ui`, `@effect/ui/html`, `@effect/ui/testing` and `@effect/ui/html/testing` imports to `effect/ui`, `effect/ui/html`, `effect/ui/testing` and `effect/ui/html/testing`. See [Effect UI](https://streamsy.dev/docs/sync/effect-ui).

### Stream declarations and handles

#### Declare singleton streams without `params` and bind with `singleton`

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

#### Use `StreamHandle` and `StreamFamily` instead of params-first stream methods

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

#### Open `View.live` readers with `open` and type them with `LiveReaders`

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

### Reading batches and offsets

#### Read batches by `offset`, flatten with `Batch.items`, and read once with `readNext`

**Breaking change:** Every stream handle result now names its position `offset`. `Batch.nextOffset`, `HeadResult.nextOffset` and `CreateResult.nextOffset` (from `create()` and `fork()`) are renamed to `offset`, matching `Collected`, `Folded`, `Decided`, `FrontierBatch` and `AppendResult`. Pass any of them back as `offset` to read on, or as `expectedOffset` to write.

Protocol read results (`ReadResult` and `ReadNextResult`) used by adapters and HTTP code keep `nextOffset`, and the HTTP header stays `stream-next-offset`.

**Breaking change:** `session` is renamed to `readNext` on stream handles and on `Streams`, and it now decodes items. It returns `LiveBatch<A>` (a `Batch<A>` plus `cursor` and `timedOut`) and fails with `FollowFailure`, like `follow`. State readers skip changes to undeclared collections, as `follow` does. Use `StreamsReader.readNext` from `@streamsy/core/protocol` for raw bytes.

**Breaking change:** `Streams.items` is removed. Import `Batch` from `@streamsy/core` and pipe into `Batch.items` to flatten a stream of batches into items.

| Before                                                | After                                                |
| ----------------------------------------------------- | ---------------------------------------------------- |
| `batch.nextOffset`                                    | `batch.offset`                                       |
| `(yield* notes.head({})).nextOffset`                  | `(yield* notes.head()).offset`                       |
| `created.nextOffset` from `create` or `fork`          | `created.offset`                                     |
| `notes.session({}, { offset, cursor })`               | `notes.readNext({ offset, cursor })`                 |
| `journal.session(params, { offset, cursor })`         | `journal.at(params).readNext({ offset, cursor })`    |
| `Streams.session(address, options)`                   | `Streams.readNext(address, options)`                 |
| `ReadNextResult` from `session`, with `messages`      | `LiveBatch<A>` from `readNext`, with decoded `items` |
| `previous.nextOffset` from `session`                  | `previous.offset` from `readNext`                    |
| `Streams.items` from `@streamsy/core/protocol`        | `Batch.items` from `@streamsy/core`                  |
| `Stream.flatMap((b) => Stream.fromIterable(b.items))` | `Batch.items`                                        |

```ts
// Before
const texts = notes.follow({}).pipe(Stream.flatMap((batch) => Stream.fromIterable(batch.items)));
const next = notes.session({}, { offset: previous.nextOffset, cursor: previous.cursor });

// After
import { Batch } from "@streamsy/core";

const texts = notes.follow().pipe(Batch.items);
const next = notes.readNext({ offset: previous.offset, cursor: previous.cursor });
```

See [Read](https://streamsy.dev/docs/streams/read), [Read next](https://streamsy.dev/docs/streams/read#read-next) and [`Batch`](https://streamsy.dev/docs/reference/core/toolkit#batch).

#### Branded, opaque offsets that round-trip from any Durable Streams server

**Breaking change:** Every read and write result now types its position with the `Offset` brand, and read and write options accept `StartOffset` or `Offset`. The remote client accepts offsets from any Durable Streams server, not only Streamsy's `16_16` digit format.

- **`Offset` is opaque:** It accepts any non-empty string except the read sentinels `-1` and `now`. Compare offsets of one stream with `compare` instead of parsing them. The remote client accepts any non-empty, non-sentinel `stream-next-offset`.
- **`StreamsyOffset`:** The format that Streamsy storage issues, carrying both brands so it is also an `Offset`. Storage records, `ZERO_OFFSET` and `MessageWindow` use it, and a Streamsy server still rejects an unknown offset with `InvalidReadRequest` or HTTP 400. Storage adapters and tests building records must use `StreamsyOffset.make` in place of `Offset.make`.
- **Branded results:** `ReadResult.nextOffset`, `ReadNextResult`, `HeadResult.offset`, `CreateResult.offset`, `AppendResult.offset`, `Batch.offset`, `LiveBatch`, `Collected.offset`, `Folded.offset`, `Decided.offset`, `FrontierBatch.offset` and the offset fields of `StreamClosed` and `OffsetMismatch` are `Offset`. Code reading them as `string` is unaffected. Pass `OffsetMismatch.actual` directly as `expectedOffset`.
- **`StartOffset` inputs:** The `offset` option of `read`, `collect`, `fold`, `follow`, `readNext`, `DurableState.reset`, `snapshotStart`, `snapshotEnd` and `changes` takes `StartOffset` (`"-1" | "now" | Offset`). `expectedOffset` takes `Offset`, and `ReadOptions` and `ReadNextOptions` are `readonly`. Arbitrary strings such as `"tail"` no longer compile, so decode stored string cursors with `Offset` first.
- **Frontier offsets:** `FrontierItem.Dirty.from` is `StartOffset` and `Dirty.offset` is `Offset`, so `handle.read({ offset: from })` compiles with no decode. The `cursors` map of `followFrontier` and `frontierActions` holds `Offset` values. A frontier row whose `offset` is not a valid `Offset` (such as an empty string) produces no `Dirty`.

| Before                                                      | After                                                                    |
| ----------------------------------------------------------- | ------------------------------------------------------------------------ |
| `read(params, { offset: savedCursor })` with a `string`     | Decode first: `Schema.decodeUnknownEffect(Offset)(savedCursor)`          |
| `append(params, items, { expectedOffset: "..." })`          | `expectedOffset` takes an `Offset` from a result                         |
| `Offset.make(...)` for a storage record                     | `StreamsyOffset.make(...)`                                               |
| `ZERO_OFFSET: Offset`                                       | `ZERO_OFFSET: StreamsyOffset`, which is still an `Offset`                |
| `new OffsetMismatch({ id, expected: "a", actual: "b" })`    | Pass `Offset` values: `Offset.make("a")`                                 |
| `DurableState.changes(address, { offset: "s:1" }, entries)` | `DurableState.changes(address, entries, { offset: Offset.make("s:1") })` |
| `cursors: Map<StreamId, string>` for `followFrontier`       | `cursors: Map<StreamId, Offset>`                                         |
| Remote client rejects a non-Streamsy `stream-next-offset`   | Remote client accepts any non-empty, non-sentinel offset                 |

```ts
import { Effect, Schema } from "effect";
import { Offset } from "@streamsy/core";

// Before
const page = notes.collect({}, { offset: savedCursor });

// After: decode a stored cursor without throwing
const page = Schema.decodeUnknownEffect(Offset)(savedCursor).pipe(
  Effect.flatMap((offset) => notes.collect({ offset })),
);
```

See [Ids and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets), [Start offset](https://streamsy.dev/docs/streams/read#start-offset) and [Consume a frontier stream](https://streamsy.dev/docs/streams/frontier#consume).

### Durable State namespace

#### Find the Durable State API on `DurableState`

**Breaking change:** State controls, guards, codecs and types moved from `StreamAddress` to `DurableState` in `@streamsy/core`, with no copy or alias left behind. Names that began with `State` or `state` drop that prefix, and wire types take an `Event` suffix so they do not clash with the `Upsert`, `Delete` and `Change` entries passed to `changes`.

`StreamAddress` keeps the address constructors `json`, `state` and `bytes`, along with the `StreamAddress` and `StateAddress` types.

**Breaking change:** `DurableState.changes` now takes `(source, entries, options?)`. Pass any value with `collections` as `source`, including a `Streamsy.state` class directly instead of an address bound with `at(params)`. Bound addresses and `StreamAddress.state` addresses still work, and the optional `options` argument moves to the end so the `{}` placeholder goes away.

| Before                                                                                                       | After                                                        |
| ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ |
| `StreamAddress.reset`, `snapshotStart`, `snapshotEnd`                                                        | `DurableState.reset`, `snapshotStart`, `snapshotEnd`         |
| `StreamAddress.isControl`, `isChange`, `isUpsert`                                                            | `DurableState.isControl`, `isChange`, `isUpsert`             |
| `StreamAddress.stateChange`                                                                                  | `DurableState.changeCodec`                                   |
| `StreamAddress.stateControl`                                                                                 | `DurableState.controlCodec`                                  |
| `StreamAddress.StateUpsert`, `StateDelete`, `StateChange`                                                    | `DurableState.UpsertEvent`, `DeleteEvent`, `ChangeEvent`     |
| `StreamAddress.StateControl`, `StateControlName`                                                             | `DurableState.Control`, `ControlName`                        |
| `StreamAddress.StateEvent`                                                                                   | `DurableState.Event`                                         |
| `StreamAddress.StateHeaders`                                                                                 | `DurableState.EventHeaders`                                  |
| `StreamAddress.StateKey`                                                                                     | `DurableState.Key`                                           |
| `StreamAddress.Collection`, `Collections`, `ValidCollections`                                                | `DurableState.Collection`, `Collections`, `ValidCollections` |
| `StreamAddress.CollectionsChange`, `CollectionsEvent`, `CollectionsEncodedChange`, `CollectionsEncodedEvent` | `DurableState.` with the same names                          |
| `StreamAddress.CollectionsDecodingServices`, `CollectionsEncodingServices`                                   | `DurableState.` with the same names                          |
| `DurableState.changes(Workspace.at(params), {}, entries)`                                                    | `DurableState.changes(Workspace, entries)`                   |
| `DurableState.changes(address, { offset }, entries)`                                                         | `DurableState.changes(address, entries, { offset })`         |

```ts
import { DurableState, StreamAddress } from "@streamsy/core";

// Before
const events = DurableState.changes(Workspace.at(params), {}, [
  StreamAddress.reset(),
  DurableState.upsert("issue", issue),
]);

// After
const events = DurableState.changes(Workspace, [
  DurableState.reset(),
  DurableState.upsert("issue", issue),
]);
```

See [`DurableState`](https://streamsy.dev/docs/reference/core/durable-state) and [Write changes](https://streamsy.dev/docs/streams/durable-state#write-changes).

### Retry flags and stream parameter failures

#### Read the retry flag as `isRetryable`

**Breaking change:** Every Streamsy error now names its retry flag `isRetryable`, matching `SqlError` and `AiError` in `effect`. `retryable` is removed with no alias across `StorageFault` and `PostgresFault` schema fields, `TransportFault` and `ProjectionFault` getters, `RunnerFailure` and Postgres CDC run status failures. Construction and encoded forms of `StorageFault` and `PostgresFault` use `isRetryable`.

**Breaking change:** `isRetryableFault` from `@streamsy/core` now returns `true` for any error whose boolean `isRetryable` property is `true`, including `ProjectionFault` and custom errors, not only `StorageFault` and `TransportFault`. It returns `boolean` and is no longer a type guard narrowing to `StreamsFault`.

The `retryable` option of the Cloudflare wakeup host keeps its name because it is a predicate on a cause, not an error property.

| Before                                                                                    | After                                                    |
| ----------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| `new StorageFault({ operation, message, retryable })`                                     | `new StorageFault({ operation, message, isRetryable })`  |
| `new PostgresFault({ operation, message, retryable })`                                    | `new PostgresFault({ operation, message, isRetryable })` |
| `fault.retryable` on `StorageFault`, `TransportFault`, `ProjectionFault`, `PostgresFault` | `fault.isRetryable`                                      |
| `failure.retryable` on `RunnerFailure` and the CDC status                                 | `failure.isRetryable`                                    |
| `isRetryableFault(error)` narrows to `StreamsFault`                                       | `isRetryableFault(error)` returns a `boolean`            |

```ts
import { StorageFault } from "@streamsy/core";

// Before
const fault = new StorageFault({ operation: "read", message: "busy", retryable: true });
const again = fault.retryable;

// After
const fault = new StorageFault({ operation: "read", message: "busy", isRetryable: true });
const again = fault.isRetryable;
```

See [Faults](https://streamsy.dev/docs/reference/core/faults) and [`ProjectionFault`](https://streamsy.dev/docs/reference/projection/faults#projectionfault).

#### Stream methods fail with `InvalidStreamParams` instead of throwing

**Breaking change:** Parameterized stream operations no longer throw `RangeError` when a param value cannot form a stream id, such as an empty string or a value containing `/`. `service.at(params)` never throws.

Every method on the returned handle (`create`, `append`, `read`, `fold`, `collect`, `decide`, `follow`, `readNext`, `head`, `remove` and `fork`) and its `address` effect bind params inside the Effect or Stream and fail with `InvalidStreamParams` from `@streamsy/core`.

`InvalidStreamParams` carries `stream` (the route template), `parameter` and `message`. `followFrontier` and `awaitFrontier` gain the same error when given a parameterized handle.

**Breaking change:** `DurableState.changes` no longer throws `TypeError` on a `null`, `undefined` or empty key. The change keeps an empty key and the State codec rejects it during encoding, so `append` fails with `EncodeFault`.

Stream classes and projection declarations with params gain `resolve(params)`, returning the same value as `at(params)` inside an Effect that fails with `InvalidStreamParams` and never throws.

Calling `at(params)` on a class or projection declaration still throws `RangeError` for code-chosen params, with `InvalidStreamParams` as its `cause`. A routed projection output whose route value cannot form an id fails with a `ProjectionFault` whose `reason` is `InvalidStreamParams`.

| Before                                                              | After                                                                                                                                       |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `notes.append({ id: "a/b" }, items)` throws a `RangeError`          | `notes.at({ id: "a/b" }).append(items)` fails with `InvalidStreamParams`                                                                    |
| `Effect.catchTags({ ... })` exhaustive over `AppendFailure<O>`      | Add `InvalidStreamParams` for a handle from `at(params)`                                                                                    |
| A declared error union for a parameterized call, like `ReadFailure` | Add `InvalidStreamParams` to the union                                                                                                      |
| `Notes.at(paramsFromRequest)` inside a handler                      | `(yield* Notes).at(paramsFromRequest)` whose methods fail with `InvalidStreamParams`, or `Notes.resolve(paramsFromRequest)` for the address |
| `projection.at(paramsFromRequest)`                                  | `projection.resolve(paramsFromRequest)`                                                                                                     |
| `DurableState.changes(...)` throws `TypeError` on an empty key      | `append` fails with `EncodeFault`                                                                                                           |
| `fault.cause instanceof RangeError` for a routed output route value | `Effect.catchReason("ProjectionFault", "InvalidStreamParams", ...)`                                                                         |

```ts
import { Effect } from "effect";

// Before: throws at the call when the workspace id contains "/"
const write = notes.append({ workspaceId }, items);

// After: a typed failure that the request handler maps to a 404 or 400
const write = notes
  .at({ workspaceId })
  .append(items)
  .pipe(Effect.catchTag("InvalidStreamParams", () => Effect.fail(new WorkspaceNotFound())));
```

See [`InvalidStreamParams`](https://streamsy.dev/docs/reference/core/faults#invalidstreamparams) and [`Streamsy.Class`](https://streamsy.dev/docs/reference/core/streamsy#streamsyclass).

### Projection faults

#### Narrow `ProjectionFault` by a tagged `reason`

**Breaking change:** `ProjectionFault.reason` is now a tagged error class instead of a string. Catch any projection fault with `Effect.catchTag("ProjectionFault", ...)`, and narrow one or more reasons with `Effect.catchReason("ProjectionFault", "TokenConflict", ...)` or `Effect.catchReasons`.

`ProjectionFault` keeps `phase` and `input`, derives `message` from `reason.message` and sets `cause` to `reason`. Construct one with `new ProjectionFault({ phase, reason: new TokenConflict({ message }) })`.

`@streamsy/projection` exports every reason class along with `ProjectionFaultReason` and `ProjectionFaultReasonTag`. Core errors are used directly when they already describe the cause: `StorageFault`, `TransportFault`, `StreamBusy`, `DecodeFault`, `EncodeFault` and `InvalidStreamParams`.

**Breaking change:** Missing input streams now fail with `InputNotFound` instead of `history-unavailable`. `InputNotFound` carries the stream id in `stream` and the message `"Input stream <id> does not exist. Create it before the first run."`. This covers `Projection.run`, `Projection.tails`, `StateTable` `sync` and `View.live` whenever the store answers `StreamNotFound` (never created or removed).

`HistoryUnavailable` now means a soft-deleted stream (`StreamGone`) or missing history after the checkpoint offset. Both `InputNotFound` and `HistoryUnavailable` are non-retryable, and runners handle them the same way: a binding with a checkpoint still runs its final `gone` unit, and startup replay skips it.

**Breaking change:** SQL failures now surface as a `StorageFault` reason that preserves the SQL error's `isRetryable` flag, instead of retrying every SQL error forever. Unique violations are non-retryable, except when two hosts race the first unit of a Views circuit: the slower host receives a retryable `TokenConflict` in phase `checkpoint` with the SQL error as `cause` and retries.

**Breaking change:** An invalid `limit` or `repairIntervalMs`, an invalid `StateTable` list `limit`, an undeclared output or a handler output value that is not an array now dies as a defect with a `RangeError` naming the option or output, where it previously failed with `invalid-options` or `invalid-output`.

**Breaking change:** `RunnerFailure.reason` and the stored failure reason of a binding hold the reason's tag, such as `"TokenConflict"`. A binding stopped by a `NonRetryable` handler error stores `"NonRetryableHandler"`. Legacy reasons stored by older releases, such as `"token-conflict"`, read as `None`.

SQL storage now fails a read of a corrupt persisted message row with a non-retryable `StorageFault` (`isRetryable: false`) where it previously died.

| Before                                                              | After                                                                    |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `fault.reason === "token-conflict"`                                 | `Predicate.isTagged(fault.reason, "TokenConflict")`                      |
| `catchIf((f) => f.reason === "retired-generation", ...)`            | `catchReason("ProjectionFault", "RetiredGeneration", ...)`               |
| `new ProjectionFault({ phase, reason: "token-conflict", message })` | `new ProjectionFault({ phase, reason: new TokenConflict({ message }) })` |
| `reason: "storage-failure"` with a `StorageFault` in `cause`        | `reason` is the `StorageFault` or `TransportFault`                       |
| `reason: "output-busy"`                                             | `StreamBusy`                                                             |
| `history-unavailable`, `identity-mismatch`, `invalid-record`        | `HistoryUnavailable`, `IdentityMismatch`, `InvalidRecord`                |
| `history-unavailable` for an input stream that does not exist       | `InputNotFound`                                                          |
| `range-unreproducible`, `retired-generation`                        | `RangeUnreproducible`, `RetiredGeneration`                               |
| `stale-epoch`                                                       | `SupersededGeneration`                                                   |
| `unsupported-composition`                                           | `UnsupportedComposition`                                                 |
| `invalid-source`                                                    | `InvalidSource`, or `DecodeFault` for an item that does not decode       |
| `invalid-output`                                                    | `OutputRejected`, `EncodeFault`, `InvalidStreamParams`, or a defect      |
| `identity-mismatch` from `Registry.awaitOffset` on a generation     | `GenerationMismatch`                                                     |
| `invalid-options`                                                   | A defect with a `RangeError`                                             |
| `RunnerFailure.reason`: `Option.some("token-conflict")`             | `Option.some("TokenConflict")`                                           |

```ts
import { Effect } from "effect";
import { Streams } from "@streamsy/core/protocol";
import { Projection } from "@streamsy/projection";

// Create a missing input stream on InputNotFound
const progress =
  yield *
  Projection.run(bound).pipe(
    Effect.catchReason("ProjectionFault", "InputNotFound", () =>
      Streams.create(input).pipe(Effect.andThen(Projection.run(bound))),
    ),
  );

// Before
const ranBefore = Projection.run(bound).pipe(
  Effect.catchIf(
    (fault) => fault.reason === "retired-generation",
    () => Effect.succeed("retired" as const),
  ),
);

// After
const ran = Projection.run(bound).pipe(
  Effect.catchReason("ProjectionFault", "RetiredGeneration", () =>
    Effect.succeed("retired" as const),
  ),
);
```

See [`ProjectionFault`](https://streamsy.dev/docs/reference/projection/faults#projectionfault) and [Faults](https://streamsy.dev/docs/projections/checkpoints#faults).

#### `Projection.wakeAt` fails the unit with `InvalidWakeTime` instead of throwing

**Breaking change:** `Projection.wakeAt(time)` no longer throws a `RangeError` for a time that is negative, fractional, not a safe integer, `NaN` or infinite. It returns the request with that time, and the pass fails before `Commit` writes anything with a `ProjectionFault` in phase `process` whose `reason` is `InvalidWakeTime`. This applies across `Commit.atLeastOnce`, `Commit.transaction` and frontier streams.

`InvalidWakeTime` is exported from `@streamsy/projection`. Its `wakeAt` field holds the bad value, and its message is `"wakeAt must be a non-negative safe integer in epoch milliseconds, got <time>"`. It is non-retryable, so an attached runner stops the binding and stores `"InvalidWakeTime"`.

| Before                                                    | After                                                           |
| --------------------------------------------------------- | --------------------------------------------------------------- |
| `expect(() => Projection.wakeAt(-1)).toThrow(RangeError)` | `Projection.wakeAt(-1).wakeAt === -1`                           |
| A handler that returns `wakeAt(NaN)` dies with a defect   | The pass fails with `ProjectionFault`, reason `InvalidWakeTime` |
| Exhaustive `Effect.catchReasons("ProjectionFault", ...)`  | Add `InvalidWakeTime`, or let the fault stop the binding        |

```ts
import { Effect } from "effect";
import { Projection } from "@streamsy/projection";

const ran = Projection.run(reminders).pipe(
  Effect.catchReason("ProjectionFault", "InvalidWakeTime", (reason) =>
    Effect.logError(`bad reminder time ${reason.wakeAt}`),
  ),
);
```

See [Timers](https://streamsy.dev/docs/projections/process#timers) and [`ProjectionFault` reasons](https://streamsy.dev/docs/reference/projection/faults#reasons).

### Storage owner

#### Reach the storage owner through `StorageOwner`

**Breaking change:** Local hosts now provide one `StorageOwner` service in place of `Storage` and `CommitBoundary`. `StorageOwner` exposes `id`, `capabilities`, `withTransaction` and `committed`. `Storage`, `CommitBoundary` and `CommitBoundaryApi` are removed from `@streamsy/core` with no alias, while `StorageShape` stays as the interface that storage adapters implement.

**Breaking change:** `StorageOwner.withTransaction` fails with `StorageFault` instead of `SqlError`. A SQL host maps every SQL error from the body, `BEGIN`, `COMMIT` or a commit hook once to a `StorageFault` with operation `transaction`, `isRetryable` from the SQL error and the `SqlError` as its cause.

**Breaking change:** Host layers now provide `StorageOwner` and no longer provide `Reactivity`. `SqlStorage.layer` and `SqlStorage.layerProtocol` take the client constructor as a `client` option (matching `BunStorage.layer`), and `SqlStorage.clientLayer` is removed. The host gives the client its `Reactivity` and closes the client with the layer. To put two owners on one client, pass `client: Effect.succeed(existing)`.

| Layer                                                   | Before                                                                                  | After                                       |
| ------------------------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------- |
| `MemoryStorage.layer(group)`                            | `Storage \| CommitBoundary \| Host<G>` and internal services                            | `StorageOwner \| Host<G>`                   |
| `BunStorage.layer(group, options)`                      | `Storage \| CommitBoundary \| SqlClient \| Reactivity \| Host<G>` and internal services | `StorageOwner \| SqlClient \| Host<G>`      |
| `DurableObjectStorage.layer(group, options)`            | The same as `BunStorage.layer`                                                          | `StorageOwner \| SqlClient \| Host<G>`      |
| `SqlStorage.layer(group)` over `SqlStorage.clientLayer` | The same as `BunStorage.layer`                                                          | `SqlStorage.layer(group, { client })`       |
| `Protocol.layer(options)` requires                      | `Storage`                                                                               | `StorageOwner`                              |
| Cloudflare object `layer` option                        | `Layer<Storage \| R, StorageFault, L>`                                                  | `Layer<StorageOwner \| R, StorageFault, L>` |
| `StorageContract({ layer })`, `faultyStorage(layer)`    | `Layer<Storage \| ...>`                                                                 | `Layer<StorageOwner>`                       |

| Before                                                                                             | After                                                         |
| -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `yield* CommitBoundary` then `boundary.withTransaction(body)`                                      | `yield* StorageOwner` then `owner.withTransaction(body)`      |
| `withTransaction(body)` fails with `E \| SqlError`                                                 | `withTransaction(body)` fails with `E \| StorageFault`        |
| `(yield* Storage).committed`                                                                       | `(yield* StorageOwner).committed`                             |
| `stream.owner: object`                                                                             | `stream.owner: OwnerId`, compared with `owner.id`             |
| `SqlStorage.layer(group).pipe(Layer.provideMerge(SqlStorage.clientLayer(PgClient.make({ url }))))` | `SqlStorage.layer(group, { client: PgClient.make({ url }) })` |

```ts
import { Effect, Layer } from "effect";
import { StorageOwner } from "@streamsy/core";
import { SqlStorage } from "@streamsy/storage";
import { PgClient } from "@effect/sql-pg";

// Before
const host = SqlStorage.layer(streams).pipe(
  Layer.provideMerge(SqlStorage.clientLayer(PgClient.make({ url }))),
);
const commit = Effect.flatMap(CommitBoundary, (boundary) => boundary.withTransaction(body));

// After
const host = SqlStorage.layer(streams, { client: PgClient.make({ url }) });
const commit = Effect.flatMap(StorageOwner, (owner) => owner.withTransaction(body));
```

`Protocol.bind` no longer throws `RangeError` for a mismatched storage owner because only one owner service exists. Each stream service carries its owner's `OwnerId` in `owner`, and a stream bound over remote wires gets its own id.

Storage adapters build an owner with `buildStorageOwner` from `@streamsy/core/internal`, and Streamsy packages read its parts with `ownerParts`. The internal `OwnerRecords`, `CommitHooks` and `ProjectionMarks` services, along with `attachOwner` and `ownerOf`, are removed. Stored data formats (owner record keys, mark rows and trigger cursors) do not change.

See [Storage contract](https://streamsy.dev/docs/reference/core/storage), [Write a storage adapter](https://streamsy.dev/docs/storage/adapter) and [`SqlStorage`](https://streamsy.dev/docs/reference/storage/sql-storage).

#### Run `Commit.transaction`, the registry and triggers on `StorageOwner`

**Breaking change:** `Transaction` and `Transaction.layer` are removed from `@streamsy/projection` with no alias. `Commit.transaction` and `Commit.transactionWithCleanup` now require `StorageOwner` and read and write their checkpoints through that owner instead of a `CheckpointStore` from context. Record keys do not change, so existing checkpoints resume.

`CheckpointStore.layer` now requires `StorageOwner`, and you only need it for `Commit.checkpoint`, `Commit.producer` and `Commit.atLeastOnce`. `CheckpointStore.layerMemory` is unchanged.

**Breaking change:** The projection registry keeps its state on the storage owner. `Projection.attach` and `ProjectionWakeup.attach` always register their runner, and `Projection.Registry.layer` requires `StorageOwner`. You can place `Projection.Registry.layer` anywhere in the layer graph and build it more than once. Each owner has its own registry, and the check for one runner per projection id runs on every host.

**Breaking change:** Passing `triggers: [X]` adds each trigger class `X` to the requirements of `Projection.attach` and `ProjectionWakeup.attach`. A missing trigger service is now a compile error instead of a local trigger that never fires. Whether a trigger runs locally or remotely is still decided from the trigger service's owner when the layer builds.

**Breaking change:** A declared output of a `Commit.transaction` projection on another owner is now a defect rather than a `ProjectionFault` with `UnsupportedComposition`. `Projection.attach` checks every declared output when its layer builds and dies with a message naming the projection, output and both owners. Direct `Projection.run` dies in the call.

`UnsupportedComposition` remains for capability limits: a commit that cannot retire, a store that cannot list, a remote output missing a protocol feature or a handler writing to a stream on another owner inside a transactional unit.

`CheckpointStoreApi` gains an optional `owner` (`OwnerId`). `CheckpointStore.layer` sets it, and `Commit.producer` creates a missing output only on that owner. Wrapping a store by spread preserves it.

`Commit` gains an optional `list(id)` member returning bindings with a live checkpoint, which the built-in commits implement and `Projection.attach` uses for startup replay. Durable attachments no longer fail on hosts without marks because every owner has them, and transaction or rescan failures of checkpoints or triggers carry the owner's `StorageFault` with operation `transaction`.

| Before                                                                                                         | After                                                                                                  |
| -------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `Layer.mergeAll(CheckpointStore.layer, Transaction.layer).pipe(Layer.provideMerge(storage))`                   | `storage` alone for `Commit.transaction`, or `CheckpointStore.layer.pipe(Layer.provideMerge(storage))` |
| `Commit.transaction` requires `CheckpointStore \| Transaction`                                                 | `Commit.transaction` requires `StorageOwner`                                                           |
| `CheckpointStore.layer` requires `CommitBoundary \| OwnerRecords`                                              | `CheckpointStore.layer` requires `StorageOwner`                                                        |
| `Projection.Registry.layer` must sit below the attach layers with `Layer.provideMerge`                         | `Projection.Registry.layer` in any position, for example in `Layer.mergeAll`                           |
| `Projection.Registry.layer: Layer<Registry>`                                                                   | `Projection.Registry.layer: Layer<Registry, never, StorageOwner>`                                      |
| `Projection.attach(p, { triggers: [X] })` requires `Storage` and the handler's services                        | It requires `StorageOwner`, the handler's services and `X`                                             |
| `ProjectionFault` with `UnsupportedComposition` for a transactional output on another owner, at the first unit | A defect when the attach layer is built, or in `Projection.run`                                        |

```ts
import { Layer } from "effect";
import { CheckpointStore, Projection } from "@streamsy/projection";

// Before
const host = Layer.mergeAll(
  Projection.attach(commandChanges, { durable: true }),
  Projection.attach(perform, { durable: true, triggers: [CommandChanges] }),
).pipe(
  Layer.provideMerge(Projection.Registry.layer),
  Layer.provideMerge(Layer.mergeAll(CheckpointStore.layer, Transaction.layer)),
  Layer.provideMerge(local),
);

// After
const host = Layer.mergeAll(
  Projection.attach(commandChanges, { durable: true }),
  Projection.attach(perform, { durable: true, triggers: [CommandChanges] }),
  Projection.Registry.layer,
).pipe(Layer.provideMerge(CheckpointStore.layer), Layer.provideMerge(local));
```

See [Run projections](https://streamsy.dev/docs/projections/run), [Attach projections](https://streamsy.dev/docs/projections/attach), [Projection registry](https://streamsy.dev/docs/projections/registry), [`Commit`](https://streamsy.dev/docs/reference/projection/commit) and [`CheckpointStore`](https://streamsy.dev/docs/reference/projection/checkpoint-store).

#### Run State tables and views on `StorageOwner`

**Breaking change:** `StateTableBackend` and `ViewBackend` are removed with no alias. `StateTable`, `FoldByKey` and `View` circuits now require `StorageOwner` and take their store from the host: SQL tables on the owner's client for a SQL host, or an in-memory store for `MemoryStorage`. You no longer wire `layerSql` or `layerMemory` to match the host.

**Breaking change:** `StateTable.migrate` and `View.migrate` are now `Effect` values instead of functions of a SQL client. Each requires `StorageOwner`, creates its tables on a SQL owner's client and does nothing on a memory owner. Run one with `yield* StateTable.migrate` or as a layer with `Layer.effectDiscard(View.migrate)`.

A State table or view can no longer target a different SQL client than the owner's. Memory view state is now scoped to each owner, so two circuits on one `MemoryStorage` host share one store separated by namespace.

| Before                                                                    | After                                         |
| ------------------------------------------------------------------------- | --------------------------------------------- |
| `StateTableBackend.layerSql`, `StateTableBackend.layerMemory`             | Nothing. The storage owner provides the store |
| `ViewBackend.layerSql`, `ViewBackend.layerMemory`                         | Nothing. The storage owner provides the store |
| `StateTable` and `FoldByKey` require `StateTableBackend`                  | They require `StorageOwner`                   |
| A `View` circuit requires `CheckpointStore \| Transaction \| ViewBackend` | It requires `StorageOwner`                    |
| `yield* StateTable.migrate(sql)`                                          | `yield* StateTable.migrate`                   |
| `Layer.effectDiscard(View.migrate(sql))`                                  | `Layer.effectDiscard(View.migrate)`           |

```ts
import { Layer } from "effect";
import { BunStorage } from "@streamsy/storage/bun";
import { View } from "@streamsy/views";

// Before
const host = Layer.mergeAll(CheckpointStore.layer, Transaction.layer, ViewBackend.layerSql).pipe(
  Layer.provideMerge(BunStorage.layer(streams, { client: { filename } })),
);

// After
const host = Layer.effectDiscard(View.migrate).pipe(
  Layer.provideMerge(BunStorage.layer(streams, { client: { filename } })),
);
```

See [State tables](https://streamsy.dev/docs/projections/state-table), [`StateTable`](https://streamsy.dev/docs/reference/projection/state-table) and [Declare and run views](https://streamsy.dev/docs/views/declare-and-run).

## @streamsy/views@0.16.0

### Maintain views from local State rows

Use `View.local` to seed (with optional pre-engine seed filtering) and incrementally update named views from State rows your application already holds. Acquire `View.localHost` in an Effect scope to run `open`, `apply`, and `close` across multiple circuits in one atomic transaction, read committed rows with `rows()`, and use the keyed output changes from `seeded` and `apply` to update downstream consumers. See [Maintain local views](https://streamsy.dev/docs/views/local).

### Publish frontier rows from `View.circuit`

`View.circuit` now supports the unified `frontier` option:

- **`frontier: true`:** Add a `Streamsy.frontier` collection to a fixed State output. The circuit excludes input frontier collections from view relations and appends direct and forwarded source offsets after its derived rows in the same transaction and append, including units that only advance input offsets.
- **`frontier: FrontierStream`:** Pass a frontier stream class (or `Projection.perGeneration` of it) in place of `true` to write frontier rows to a separate frontier stream as part of the unit.

An input that closes emits a row with `closed: true` (under `frontier: true`, a closed input's row is upserted again on later units with the same value); a removed or expired input emits no row. (`View.live` does not emit frontier rows.) See [Publish frontier rows](https://streamsy.dev/docs/views/routing-and-frontiers#publish-frontier-rows) and [Publish a frontier](https://streamsy.dev/docs/projections/frontier).

## @streamsy/views@0.15.0

### Require Effect 4.1.5 and Alchemy beta.87

**Breaking change:** Streamsy now requires `effect` and any `@effect/*` peers at `^4.1.5`. Upgrade the Effect family together.

The optional Alchemy integration requires exactly `alchemy@2.0.0-beta.87` and `@alchemy.run/cloudflare@2.0.0-beta.87`. Install both when using `@streamsy/serve/alchemy`.

On Node, `Node.listener` leaves the answer before the routes serve and after they stop to Effect's `NodeHttpServer`. It stays 503 with the body `service unavailable` and `Retry-After: 1`. It now has `Cache-Control: no-store` and keeps the connection open. With Effect 4.1.5 and Streamsy 0.14.0, such a request got no answer. Bun and Deno answer 503 instead of 404 in the same gap. See [the Node listener](https://streamsy.dev/docs/reference/serve/node).

`expiresAt` and `Stream-Expires-At` follow Effect 4.1.5 `DateTime.make`, which also accepts the zone names `UTC`, `UT`, `EST`, `EDT`, `CST`, `CDT`, `MST`, `MDT`, `PST` and `PDT`, such as `Sat, 01 Jan 2028 00:00:00 UTC`.

## @streamsy/views@0.14.0

### Use `generation` instead of `version` on projections and Views circuits

**Breaking change:** Projection and Views circuit declarations now use `generation` alone to version stored state and rebuilds, and reject any defined `version` with `RangeError`.

- **Declarations:** Remove `version: 1` to keep the existing generation. For any other version, remove `version` and raise `generation` above every generation the `id` has previously used.
- **Types and custom stores:** `ProjectionKey`, `Unit`, and the derived declaration and binding types no longer have a `version` field. If custom stores or handlers included `key.version` or `unit.version` in storage keys, substitute the literal `1` to preserve keys for the former default version. Passing a key object with a defined `version` other than `1` to `recordKey`, `Projection.forget`, or a `fromStore` checkpoint store throws `RangeError`.
- **Unchanged:** `View.fn(name, version, implementation)` keeps its function version argument.

When upgrading a declaration that used a `version` other than `1`, stop the old runners, retain full input history, and prepare output addresses before starting the upgraded process. Let the new generation catch up and move readers before retiring the old binding with a one-off 0.13.0 script that only calls `retire`. See [Migrate a declaration that set `version`](https://streamsy.dev/docs/projections/checkpoints#migrate-a-declaration-that-set-version).

### Run Views on Postgres, MySQL, and in memory

`@streamsy/views` now supports PostgreSQL, MySQL, and in-memory `MemoryStorage` hosts alongside SQLite and Cloudflare Durable Objects.

**Breaking change:** `View.circuit` now requires a `ViewBackend` service. Provide `ViewBackend.layerSql` (for SQLite, Postgres, or MySQL) or `ViewBackend.layerMemory` (for `MemoryStorage`) alongside `CheckpointStore.layer` and `Transaction.layer` over the same storage layer. Code that names a circuit's commit type now uses `Commit.TransactionCommit`.

```ts
import { Layer } from "effect";
import { CheckpointStore, Transaction } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";
import { ViewBackend } from "@streamsy/views";

const host = Layer.mergeAll(CheckpointStore.layer, Transaction.layer, ViewBackend.layerSql).pipe(
  Layer.provideMerge(BunStorage.layer(group, { client })),
);
```

- **SQLite and Durable Objects:** Keep calling `View.migrate(sql)` at startup. If the host also uses `StateTable`, call `StateTable.migrate(sql)`. See [Choose a host](https://streamsy.dev/docs/views/declare-and-run#choose-a-host).
- **Postgres and MySQL:** Compose `CheckpointStore.layer`, `Transaction.layer`, and `ViewBackend.layerSql` over `SqlStorage`, and run `View.migrate(sql)` at host startup (safe across concurrent hosts). On MySQL (tested on MySQL 8.4.11), install `@streamsy/storage` at the same version for the `READ COMMITTED` transaction isolation Views relies on. Neither dialect imposes a length limit on row keys or sort keys, but snapshot arrangement identifiers must fit in 255 UTF-8 bytes (including prefix, encoded State key, and collection name); an overlong identifier or a row/owner key containing a lone surrogate fails the unit with a non-retryable `ViewDataFault`. See [Postgres](https://streamsy.dev/docs/views/postgres) and [MySQL](https://streamsy.dev/docs/views/mysql).
- **In memory:** Compose `CheckpointStore.layer`, `Transaction.layer`, and `ViewBackend.layerMemory` over `MemoryStorage.layer(group)`. Checkpoints, operator state, and output streams commit together in memory with no SQL client or migration. See [Run Views in memory](https://streamsy.dev/docs/views/memory).

### Read live Views snapshots with `View.live`

Declare in-memory views with `View.live` and open a reader with `at(params)` inside an Effect scope. The reader maintains its own memory host and exposes `snapshot` (all committed views and their input offsets together), `snapshots` (a live stream of updates), and `caughtUp` (waits for the initial replay). Works in browsers, tests, or any Effect process—provide remote State services with `RemoteStreams` to follow server streams and compare committed input offsets against write offsets. See [Live snapshots](https://streamsy.dev/docs/views/live).

### Break row-key ties consistently across backends

When rows have equal sort terms, Views now breaks ties by encoded row key in SQLite order across all backends. This can change which rows `top` emits and how floating-point sums round when keys contain supplementary Unicode characters. SQLite keeps the same stored key bytes and table layout.

If an existing view already wrote affected results, raise its circuit's `generation` to rebuild from retained input history and switch readers once it catches up. See [Lifecycle](https://streamsy.dev/docs/views/lifecycle).

## @streamsy/views@0.13.0

### Maintain incremental SQL views with `@streamsy/views`

`@streamsy/views` is now published. Install it with `bun add @streamsy/views @streamsy/projection @streamsy/core effect`.

Build relations over `Streamsy.state` collections with `View.from`, then join, filter, select, group with `View.count`, `View.sum`, `View.min` and `View.max`, and take a bounded `top`. `View.circuit` compiles the relations into one projection. Each unit updates only the affected keys in SQLite operator tables, appends the changed rows to generation-addressed State output streams, and commits the input checkpoint in the same transaction. Wrap the output with `Projection.perGeneration` and create the tables with `View.migrate`.

Views supports SQLite only: Bun SQLite and Cloudflare Durable Object SQLite. `View.migrate` fails on Postgres and MySQL.

The package is pre-1.0. When you change a circuit's plan, raise its `generation` so the binding rebuilds into a fresh namespace and output stream. A circuit whose stored plan hash differs fails with `PlanChanged`. A later release that changes the operator-table layout will mark it as a breaking change, and you raise `generation` on every affected circuit when you upgrade. [Views](https://streamsy.dev/docs/views)
