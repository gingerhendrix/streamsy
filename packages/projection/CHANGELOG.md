## @streamsy/projection@0.21.0

### Upgrade checklist for 0.21

#### Actions to take before and during an upgrade to 0.21

Take these steps in order before you upgrade hosts or run your first `trim` or `compact`.

- **Back up SQL databases before starting 0.21.** The first open automatically upgrades the storage schema to version 4 on SQLite (Bun, Node, Deno, and Durable Objects) and Postgres, and version 5 on MySQL, even if you never trim or compact. Older Streamsy versions refuse to open the upgraded database with a non-retryable `StorageFault` (`operation: "migration.open"`), so rolling back requires a backup. Stop older processes against the database first. See [SQL storage migrations](https://streamsy.dev/docs/reference/storage/sql-storage#sqlstoragelayer).
- **Upgrade servers before clients that send `"-1"` for appends or forks.** A server on 0.20 or older answers `Stream-Expected-Offset: -1` and `Stream-Fork-Offset: -1` with 400. Trigger cursors also start and rescan at `"-1"`, which older versions cannot read. See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes) and [Fork](https://streamsy.dev/docs/streams/create#fork).
- **Update every client before the first trim or compact.** Any client that reads a stream after a `trim` or a `compact` (including a State stream `compact`) must understand `OffsetGone` and the `stream-earliest-offset` header. A 0.20 client reports HTTP `410` as `StreamGone`, as if the stream were deleted. Update `@streamsy/sync` clients and `StateTable` hosts to 0.21 so they restart from `"-1"` automatically. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Expose `stream-earliest-offset` in browser CORS policies.** If a browser on another origin reads your streams, add `stream-earliest-offset` to `exposedHeaders` before the first trim or compact. Without it, the browser hides the header and even a 0.21 client reports a trimmed stream as deleted. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **Let triggers pass `through` before compacting their frontier stream.** A trigger keeps no rows and skips `reset`. If a trigger is behind `through` when its frontier stream is compacted, it misses deletes of removed sources and does not schedule the run that clears their outputs. See [Trigger streams](https://streamsy.dev/docs/projections/attach#trigger-streams).
- **Stay within Durable Object compact limits.** On Cloudflare Durable Objects, compact in steps of about 100,000 messages and keep a stream under about 300,000 live rows. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Replace `ZERO_OFFSET` imports with `"-1"`.** `@streamsy/core` no longer exports `ZERO_OFFSET`. Pass `"-1"` (typed as `InputOffset`) for initial reads, first-append expectations, empty forks, and initial cursors. See [IDs and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets#inputoffset).

### OffsetGone, start offset "-1", and ZERO_OFFSET removal

#### Reads can fail with `OffsetGone`, and `ZERO_OFFSET` is no longer public

`OffsetGone` reports that a stream still exists but no longer has all the messages after the offset you read from. It carries the stream `id`, your `offset`, and `earliest`, the lowest offset that a read can still continue from. Read from `"-1"` to start again with the messages that are left. Retrying at the same offset fails again.

```ts
const items = orders
  .read({ offset: saved })
  .pipe(Stream.catchTag("OffsetGone", () => orders.read({ offset: "-1" })));
```

A reader gets `OffsetGone` after a [trim](https://streamsy.dev/docs/streams/trim) or a [compact](https://streamsy.dev/docs/streams/compact) (including a State stream `compact`) that removed messages it had not read.

- **HTTP:** The server answers `410` with `Stream-Earliest-Offset` and `cache-control: no-store`. A `410` without `Stream-Earliest-Offset` still means the stream was deleted. `RemoteStreams` maps the two to `OffsetGone` and `StreamGone`. An older client reports both as `StreamGone`.
- **Projections:** An input that fails with `OffsetGone` stops its binding with `ProjectionFault` and reason `HistoryUnavailable`, unless `onOffsetGone` restarts it. The checkpoint stays.
- **Sync:** A follower that gets `OffsetGone` starts again from `"-1"` on the same replica. The same trim point twice in a row ends the follower with `SyncStreamFault`.
- **`StateTable`:** `sync()` and the table runner start again from `"-1"` in one transaction.

**Breaking change:** `ReadError`, `ReadNextError`, `ReadFailure`, `FollowFailure`, and `Sync.StreamFaultReason` now include `OffsetGone`. Add an `OffsetGone` case to each exhaustive match over these types.

**Breaking change:** `@streamsy/core` no longer exports `ZERO_OFFSET`. Use `"-1"` in its place:

| Before                                           | After                                     |
| ------------------------------------------------ | ----------------------------------------- |
| `read({ offset: ZERO_OFFSET })`                  | `read({ offset: "-1" })`                  |
| `append(items, { expectedOffset: ZERO_OFFSET })` | `append(items, { expectedOffset: "-1" })` |
| `fork(source, { forkOffset: ZERO_OFFSET })`      | `fork(source, { forkOffset: "-1" })`      |
| A cursor before the first read                   | `"-1"`, with the type `InputOffset`       |

`forkOffset: "-1"` is new and creates an empty child. Over HTTP, send `Stream-Fork-Offset: -1`. A repeated create matches with either spelling. Upgrade servers before clients that send `"-1"`, because a 0.20 or older server answers 400.

To check that a stream is empty, read one page from `"-1"`. When comparing against a tail, use the `offset` that `head` or `create` returned. A saved zero offset still works.

See [Read errors](https://streamsy.dev/docs/streams/read#errors) and [Fork](https://streamsy.dev/docs/streams/create#fork).

#### `"-1"` is the start of a stream for appends and trigger cursors

Pass `expectedOffset: "-1"` to append only when nothing was ever appended to the stream. Over HTTP, send `Stream-Expected-Offset: -1`.

```ts
yield * orders.append([{ type: "opened" }], { expectedOffset: "-1" });
```

If the stream already has an append, the call fails with `OffsetMismatch` and writes nothing. A saved zero offset still works as `expectedOffset`. `"now"` is not a valid `expectedOffset`: HTTP answers 400, and an untyped `Writer.append` call fails with `InvalidAppendRequest`.

A projection trigger starts at `"-1"` before its first read, and `registry.rescan` resets its cursor to `"-1"`. A cursor saved as the zero offset by an older version still works, so upgrading requires no data change. An older version cannot read a saved `"-1"`, so rolling back after a rescan fails that trigger until you upgrade again.

**Breaking change:** `OffsetMismatch.expected` and `AppendOptions.expectedOffset` are now `InputOffset` (`Offset | "-1"`). Update code that reads `OffsetMismatch.expected` as an `Offset` to handle `"-1"`.

Upgrade servers before clients that send `expectedOffset: "-1"` over `RemoteStreams`. A server on 0.20 or older answers 400.

See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes).

### Trim and compact streams

#### Compact a Durable State stream

The handle of a `Streamsy.state` declaration gains `compact({ through })`. It removes the messages at or before `through` and stores a snapshot of the live rows at that offset in their place, so a State stream does not need to keep every historical change forever.

```ts
const { offset } = yield * workspace.head();
const { removed } = yield * workspace.compact({ through: offset });
```

A compact sets the stream's trim point, just as a trim does. A reader behind `through` receives `OffsetGone`, and a read from `"-1"` receives the snapshot followed by newer messages, yielding the same rows as the full history. Readers at or past `through` see no disruption. A `StateTable`, its runner, and a `@streamsy/sync` replica restart from `"-1"` automatically. A projection input stops with `HistoryUnavailable` unless `onOffsetGone` restarts it.

Appends can continue during a compact, and a repeated call covering the same offset removes nothing (`removed: 0`). `compact` works on every storage host. It fails with the new error `InvalidTrimRequest` when `through` is not a message offset, when a snapshot is open at `through`, or when the stream is a fork or has forks. Forking a compacted stream fails with `CreateConflict`. Over `RemoteStreams`, `compact` fails with `NotSupported`, so call it in the process that owns the storage.

Keep these rules in mind before running your first compact in production (see [Compact](https://streamsy.dev/docs/streams/compact)):

- Update every client to a 0.21 version that handles `OffsetGone` first, and expose `stream-earliest-offset` in browser CORS policies.
- Let every trigger reading a frontier stream pass `through` before compacting that stream.
- A `txid` survives only for the last write of each live row.
- A handler that counts changes, was behind `through`, and restarts sees the snapshot rows as new upserts.
- A SQLite file shrinks only after a `VACUUM`. On Postgres, run `ANALYZE` after a large import and before the first compact. On Durable Objects, compact in steps of about 100,000 messages and keep streams under about 300,000 live rows.

#### Trim or custom-compact JSON, bytes, and custom streams

Non-State stream handles (JSON, bytes, and `Streamsy.custom`) gain two methods to remove old messages: `trim({ through })` removes all messages at or before `through`, and `compact({ through, replace })` stores the messages returned by `replace` in their place.

```ts
yield * weather.trim({ through });

// Keep only finished job messages.
yield * jobs.compact({ through, replace: Stream.filter(({ item }) => item.kind === "finished") });
```

`replace` receives each old message as a `Streamsy.Stored` value carrying `item` and `offset`. Returning that `Streamsy.Stored` value copies the message byte for byte in storage, while returning `{ item }` writes a new message. `replace` can run more than once if another trim or compact commits first, so it must have no side effects. Streamsy does not define message age, so your application chooses `through`. [Trim](https://streamsy.dev/docs/streams/trim) shows a fold that tracks daily cutoffs from timestamps in messages.

A reader behind the cut receives `OffsetGone` and starts again from `"-1"`. A stream that is a fork or has forks cannot be trimmed, and a trimmed stream cannot be forked. Over `RemoteStreams`, both `trim` and `compact` fail with `NotSupported`, so call them in the process that owns the storage.

#### Reader, projection, `StateTable`, and transport behavior

- **Projections:** Set `onOffsetGone: { weather: "restart" }` on a declaration to read that input from `"-1"` again after a trim or compact. The slice then has `from: "-1"`, and saved fold state stays. The default (`"fail"`) stops the binding with `HistoryUnavailable`. See [Inputs behind a trim](https://streamsy.dev/docs/projections/run#inputs-behind-a-trim).
- **Pinned retries:** A projection retrying a pinned unit fails with `RangeUnreproducible` when a trim or compact removed messages of that unit. A unit starting at an offset detects this through `OffsetGone`. A unit starting at `"-1"` checks the input's trim point stored on the pin (earlier pins without it still load). An input over `RemoteStreams` carries no trim point, so the retry cannot always detect the compact. Let pending units settle before you compact their input.
- **`StateTable` snapshots:** A `StateTable` runner unit that reads a `reset` (from a compact or appended by your application) now applies the rest of the stream in the same transaction, matching `table.sync()`. Readers transition from the old rows to the current rows in one step and never see partial snapshot rows. That transaction is longer when many messages follow the `reset`, and `table.offset()` can be ahead of the runner's checkpoint until the runner reads the same messages.
- **Remote triggers:** A remote trigger whose trigger stream was trimmed logs a warning and reads from `"-1"` instead of stopping.
- **HTTP caching:** Catch-up reads from the start now return `cache-control: private, no-cache` (or `public, no-cache`) instead of `max-age=60`, so caches revalidate with `etag`. Other pages keep their cache lifetimes.
- **WebSockets:** A live socket behind a trim or compact closes with `4100`, and the client gets `OffsetGone` on its follow-up HTTP read.

#### Protocol and storage adapter changes

**Breaking change:** This affects only code that implements the protocol or a storage adapter directly.

- A custom `Writer` must add `compact`, `trim`, and `replace`. Each can fail with `NotSupported`.
- A custom `StorageShape` must store the optional `horizon` field on stream records, handle the new `ReplacePrefix` operation in `mutate` (checking `expectedCreatedAt` and `expectedHorizon`, and setting `horizon` to the trim point of `through`), and add the new cases to exhaustive matches on `Operation`, `OperationResult`, and `MutationRejected.reason`.

See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).

### Start remote State readers from a snapshot

#### Start a remote State reader from the current rows

A remote reader starting a Durable State stream from the beginning can now receive the current rows in one response instead of replaying the full history, then follow the stream as before. Storage does not change.

On the server, pass the tables to serve to `Http.routes`:

```ts
Http.routes(group, {
  prefix: "/streams",
  access: "read",
  snapshots: [StateTable.snapshots(WorkspaceTable)],
});
```

On the client, set the new `RemoteStreams` option:

```ts
RemoteStreams.layer(group, { baseUrl, snapshot: "materialized" });
```

`@streamsy/sync`, `View.live`, and `Streams.follow` need no other change. A server without a snapshot source for the stream falls back to the ordinary history read, so setting the client option first is safe. Use it for readers that keep rows, not for projections that process every individual change.

In the owner process, `table.snapshot()` on a bound `StateTable` syncs the table and returns every row with the offset to follow from.

See [Start from a snapshot](https://streamsy.dev/docs/servers/snapshots).

### Projection inventory, drop, and owned stream records

#### `Projection.inventory` and `Projection.drop` manage projections from stored records

Each projection unit now records every exclusively owned generation output of its binding (routed or not). `Projection.retire` reads those records alongside the declared address, so it also finds streams named by an earlier route of the output. Bindings that ran before 0.21 record their owned outputs on their next unit, with no stored key or format change.

- **`Projection.inventory(declaration | { id })`** lists every stored binding of a projection id across all generations, with its encoded params, record status (`"live"`, `"retired"`, or `"absent"`), and owned stream count. It requires no declaration in code.
- **`Projection.drop(declaration | { id }, options?)`** retires every binding of the projection id from stored records alone, removes or closes their owned streams (`streams: "remove"` by default, or `"close"`), and deletes the id's pending marks and trigger cursors.
- **`CheckpointStoreApi`** adds the optional `inventory` method (provided by `fromStore`) and exports the `StoredBinding` type.

See [`Projection.inventory`](https://streamsy.dev/docs/reference/projection/runners#projectioninventory) and [`Projection.drop`](https://streamsy.dev/docs/reference/projection/runners#projectiondrop).

### Observe streams without renewing sliding TTL

#### Reads can opt out of sliding TTL renewal with `touch: false`

`ReadOptions` and `ReadNextOptions` accept `touch?: boolean` (default `true`). Passing `touch: false` observes a stream created with `ttlSeconds` without extending `expiresAt` or committing a renewal. Existing reads without `touch` behave as before.

```ts
const page = reader.read(id, { offset, touch: false });
const next = reader.readNext(id, { offset, cursor, touch: false });
```

#### HTTP `Stream-Touch: false` header

A `GET` request carrying `Stream-Touch: false` reads a stream without renewing its sliding TTL across catch-up reads, long polls, and SSE. Any other value, or no header, keeps the protocol's renewal. `Http.routes` lists `Stream-Touch` in its `OPTIONS` preflight `access-control-allow-headers` so browser readers can send it.

`RemoteStreams` sends `Stream-Touch: false` whenever a `read` or `readNext` passes `touch: false`. A server that ignores the header still renews the TTL, so sending it is safe against older servers. Live reads over `live: "websocket"` do not carry the header.

See [`Stream-Touch`](https://streamsy.dev/docs/reference/http/protocol#stream-touch).

#### Projection reads observe sliding-TTL inputs

All projection input reads now pass `touch: false`, including `Projection.attach`, `ProjectionWakeup.attach`, `Projection.follow`, `Projection.run`, `pass`, `current`, catch-up checks, `StateTable`, triggers, and `View.circuit` projections.

Before, each projection read renewed a sliding-TTL input, and that renewal commit woke the attached binding again in a loop. Now a binding runs once per write and goes idle. Because projections observe their inputs without keeping them alive, an input read only by projections expires when its TTL runs out unless a client reads it with renewal or appends to it. Over HTTP, projection reads send `Stream-Touch: false` (an older server ignores the header and still renews the TTL). No code changes are needed.

See [Attach a projection](https://streamsy.dev/docs/projections/attach).

### Protocol and projection spans start with their attributes

#### Spans carry their attributes from creation

- **Protocol spans:** `Protocol.create`, `Protocol.append`, `Protocol.head`, `Protocol.read`, `Protocol.readNext`, and `Protocol.expireIfNeeded` now set `streamsy.stream.id` when the span starts. Before, the first step inside the operation added it, so an operation interrupted early ended without `streamsy.stream.id`.
- **Projection pass spans:** `Projection.pass` now sets `streamsy.projection.inputs`, `streamsy.projection.generation`, and (for bindings with params) `streamsy.projection.params` when the span starts. Before, a pass interrupted before its first step ended with only `streamsy.projection.id`.

Span names and span counts are unchanged.

### Export `Projection.Runnable`

#### `Projection.Runnable` names the runner constraint

`Projection.run`, `Projection.pass`, and `Projection.follow` accept any bound projection `B extends Runnable`. When you pass a declaration instead of a bound projection, the compiler error names `Runnable`. `@streamsy/projection` now exports that type as `Projection.Runnable`, with a doc comment explaining that you should pass `declaration.singleton` or `declaration.at(params)`. Keep using `Projection.Bound` as the constraint in your own helper functions.

See [Runners](https://streamsy.dev/docs/reference/projection/runners).

### Projection runner and StateTable fixes

#### Retries, pinning, and frontier outputs

- **Jittered default binding retry:** Without `bindingRetry.schedule`, failed bindings backed off at exact 1 s, 2 s, 4 s intervals up to 1 hour, causing simultaneous retries. The default schedule now jitters each delay by up to 20% either way (capped at 1 hour, unlimited attempts), matching the pass retry schedule.
- **`Projection.process` with a frontier stream pins before running:** Without `transaction: true`, a `Projection.process` binding with `frontier` ran its handler before saving the input range, so a retry after more items arrived received a wider range and a different `unit.idempotencyKey`. It now pins the range and frontier producer position before running the handler, and producer-path pins preserve `unit.due` across retries so retries see the same items, `due`, and `idempotencyKey`. See [Delivery guarantees](https://streamsy.dev/docs/projections/guarantees).
- **Quiet inputs stay identical on pinned retry:** When a pinned unit retried after a failure, an input with no new items was rebuilt with `upToDate: false` (and, on a first unit, `from` at the stream's start offset instead of `"-1"`), even though the first attempt saw `upToDate: true`. The pin now preserves `from`, `nextOffset`, and `upToDate` for quiet inputs so retries see the exact same slice. Pins saved by earlier versions still load and retry as before.
- **Frontier streams keep advancing after `Projection.forget`:** After `Projection.forget`, a rebuilt binding started at producer sequence 0 and a frontier stream answered `Duplicate` until the new run passed the earlier run's sequence count, stalling `Frontier.await`. On frontier streams (both `Projection.frontier` and the `frontier` option without `transaction: true`), the producer path now advances past an earlier run's sequence on `Duplicate` and appends the row. Other outputs still drop earlier-run sequences.

#### Reads, catch-up, triggers, and `StateTable`

- **`Projection.current` matches `Projection.run` on the first unit:** On a binding's first unit, `Projection.current` included a range for an empty input moving off `"-1"`, causing folds reading `unit.ranges` or `unit.idempotencyKey` to differ from `Projection.run`. `current` now omits ranges for empty first-unit inputs while still reporting their start offsets.
- **Fixed empty tails stay caught up:** `Projection.lag` and `Projection.caughtUp` previously treated any later append as unread against a `Projection.tails` vector captured while the stream was empty. Local storage reads (which carry message offsets) now count only messages at or before the captured tail. Remote HTTP reads without per-message offsets still count any message.
- **Input names matching `Object.prototype` keys:** Inputs named like `constructor`, `toString`, or `hasOwnProperty` missed their final close unit, prevented `Projection.lag` from reporting caught up, and failed pinned retries with `InvalidRecord`. Checkpoint lookups now read own keys only.
- **Remote trigger follower avoids redundant reads:** After each commit, a remote trigger follower re-read from the offset it had just read past (dropping and reopening the socket under `live: "websocket"`). It now advances from the offset returned by the previous page.
- **`StateTable` ignores fiber `SafeIntegers`:** On `BunStorage`, running with `SqlClient.SafeIntegers` set to `true` caused `StateTable` SQL reads to return `bigint` values and fail on snapshot starts with a `BigInt` addition `TypeError`. `StateTable` now reads its own SQL integers as numbers while leaving handler SQL queries with the application's setting.

### Routed projection rebuilds and unlocked record listing

#### Routed rebuilds no longer append to streams from an earlier run

After `Projection.forget` with a bare key or `CheckpointStore.remove`, route records of a routed binding stayed live, so a rebuild could append to streams that still held rows from the old run. The first unit of a routed binding with no checkpoint now marks the binding's existing route records forgotten before the handler runs, in the same transaction. `open` then reclaims a stream only when it is empty and open, and fails with `OutputRejected` otherwise. Remove those streams or raise `generation` to rebuild.

On MySQL, forgetting stale route records reads the list without a range lock and locks each existing record by key, so a first unit does not wait on neighbouring bindings or recreate a record deleted by a concurrent `Projection.retire` or `Projection.drop`.

To support this, `OwnerRecordsApi.list` and `EncodedStore.list` accept an optional `{ lock: false }` (which lists without locks on MySQL), and `RouteRecords.forget` accepts `pointLocks: true`. All other listings keep their locks.

## @streamsy/projection@0.20.1

### Forward `closed: true` when a source closes without a write

A chained projection with `frontier: true` or `frontier: X` now forwards `closed: true` when a source closes without another write. This applies when your projection reads a State input with a frontier collection. Before, the downstream projection could miss the close. `View.circuit` had the same fault.

You do not need to change your code. Rows written before this release do not change. If a chained projection already lost a close, rebuild it to get the closed row.

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier#the-rows).

## @streamsy/projection@0.20.0

### Placements, object links and circuits keep their declarations readable

A placement and an object link now keep what they were declared with, so a tool can read them without calling them.

- `Placement` is now a union on `kind`: `"stream"` from `Placement.byStream()`, `"key"` from `Placement.byKey()`, and `"route"` from `Placement.byRoute(rules)`. Only a `"route"` placement has `rules`: the rules you passed, in order. The rule type is exported as `PlacementRule`.
- The `stream` of a rule built from a stream class exposes the class `key` and route `template`, so a tool can tell which stream each rule routes. Both are optional, and a parse-only object is still accepted.
- `ObjectLink.make(options)` returns a link with `access` (`"read"`, `"append"` or `"full"`) and `placement`, next to the existing `group` and `prefix`.

```ts
const placement = Placement.byRoute([
  Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` }),
]);
const link = ObjectLink.make({ group, prefix: "/__notes", placement, access: "read" });

link.access; // "read"
if (link.placement.kind === "route") link.placement.rules[0]?.stream.key; // "@streamsy/core/Stream/Notes"
```

Routing does not change. The router still calls `placement.name`. A `Placement` built by hand as `{ name }` no longer type-checks: add `kind: "key"`, or use `Placement.byKey(name)`.

### Circuits describe themselves

`View.describe(declaration)` returns a plain, frozen description of a `View.circuit` or `View.circuitOutputs` declaration: its input collections, its output States, and each view's operators with their kinds and edges. Operator names match the `operator` that `ViewDataFault` and `PlanCheckFailed` report. The description holds no expressions. Any other value gives `Option.none()`.

```ts
const description = Option.getOrThrow(View.describe(circuit));

description.sources; // [{ state: "@streamsy/core/Stream/Shop", collection: "order" }, ...]
description.views[0]?.operators; // [{ name: "filter/0", kind: "filter", inputs: [...] }, ...]
```

The new types `CircuitDescription`, `CircuitSource`, `CircuitOutput`, `CircuitView`, `CircuitOperator` and `CircuitOperatorInput` are exported from `@streamsy/views`.

### `Protocol.bindOwned` binds streams over a local protocol with their `Owned` markers

`Protocol.bindOwned(protocol, group)` from `@streamsy/core/protocol` is `Protocol.bind` for a local protocol layer. Its output is `Streamsy.Host<G>`: each stream service and its `Streamsy.Owned` marker, as a storage layer's own `layer(group)` gives. Use it when a host binds several groups over one protocol layer that it was given:

```ts
const protocol = BunStorage.layerProtocol(options);
const storage = Layer.mergeAll(
  protocol,
  Protocol.bindOwned(protocol, orders),
  Protocol.bindOwned(protocol, wakes),
);
```

`protocol` must provide the `StorageOwner` that its reader and writer use, as every `layerProtocol` of a storage package does. A remote protocol provides no owner, so passing one is a compile error. `Protocol.bind` still gives no markers. The projection's owner checks still run.

`asOwned` stays in `@streamsy/core/testing`, for a test that builds a stream service by hand.

### `ProjectionWakeup.attach` states its services as `Projection.attach` does

The `next` and `run` effects of a `ProjectionWakeup.attach` wakeup now require the same service type that the `Projection.attach` Layer of the declaration requires. A generic function that takes a declaration can provide the services of one to the other with no type assertion. The `Streamsy.Owned` markers of the triggers remain a separate requirement.

**Breaking change (types only):** `next` now lists the services of the handler and of `bindingRetry.onExhausted`, as `run` does. Code that provides `run` with all of its services and `next` with fewer no longer compiles. Provide both with the same services. `StreamsyObject` hosts already do.

### `RemoteStreams` reads live over WebSockets

`RemoteStreams.layer` and `RemoteStreams.layerProtocol` accept `live: "websocket"`. `readNext` and the live phase of `follow` then hold one socket for each stream, using the `streamsy-live.v1` extension that `StreamsyObject.make({ live: { websocket } })` serves. An idle reader no longer keeps a Durable Object awake.

In this mode the layer also requires `Socket.WebSocketConstructor` from `effect/socket`:

```ts
RemoteStreams.layer(group, { baseUrl, live: "websocket" }).pipe(
  Layer.provide([FetchHttpClient.layer, Socket.layerWebSocketConstructorGlobal]),
);
```

- A host that answers `426`, such as Bun, Node or Deno, is read with long-poll. The client tries the upgrade again after 5 minutes.
- A dropped socket fails `readNext` with a retryable `TransportFault`. `Streams.follow` reconnects from its offset.
- `headers` are sent on the handshake. That needs a constructor that accepts them, such as `BunSocket.layerWebSocketConstructor`. The global constructor fails with a `configuration` fault.
- A value typed as `RemoteStreams.Options` now gives a layer that requires the constructor. Provide one, or type the value more narrowly.

`live: "long-poll"` and `live: "sse"` do not change.

See [Follow streams over WebSockets](https://streamsy.dev/docs/servers/cloudflare/live-sockets).

### Spans name the projection and stream they belong to

Projection and stream protocol spans now carry `streamsy.*` attributes, so a trace can be joined to the projections and streams of an app:

- `Projection.pass` has `streamsy.projection.id`, `streamsy.projection.inputs` (the stream ids the pass reads), `streamsy.projection.generation` and, for a binding with params, `streamsy.projection.params` (the canonical JSON of the encoded params).
- `Protocol.create`, `Protocol.append`, `Protocol.head`, `Protocol.read`, `Protocol.readNext` and `Protocol.expireIfNeeded` have `streamsy.stream.id`, the stream the operation acts on.

Every span that starts inside a `Projection.pass`, including the handler's own spans, `ViewsSql.process` and in-process protocol spans, also has `streamsy.projection.id`. A read inside a pass therefore names both the projection and the input stream it reads. Other pass attributes stay on the pass span.

The attributes hold ids and route params only, never items, state or message data.

### `@streamsy/sync` fixes: one `linger`, failed entries, key rules

**Breaking change:** no type changes, but three behaviours change. A replica closes one `linger` earlier, `update` throws when a patch changes the key field, and an `entry` after a circuit failure gets a new entry.

| 0.19.0                                                                                                                             | Now                                                                                                                                                             |
| ---------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| After the last release, an entry waits `linger` to close, then its replica waits `linger` again before its follower stops          | The replica stops in the transition that closes its last entry. Under `Live.Query` it lives for `idleTimeToLive + linger`                                       |
| A new `entry` or `watch` for a query whose local circuit failed got the same entry and failed at once with the old failure         | It gets a new entry with a new key. The failed entry keeps its failure for the handles that hold it and closes, without `linger`, when the last one releases it |
| `tx.at(State, params).item.update(key, { id: "other" })` wrote a row whose key field disagreed with its key                        | It throws `TypeError`. A patch may repeat the same key                                                                                                          |
| `upsert` accepted `NaN` and `Infinity` key fields                                                                                  | They throw `TypeError`. A key field is a non-empty string or a finite number                                                                                    |
| A warm `Live.Query` wrote its current result to the cache twice                                                                    | It writes the current result once, then one element per commit                                                                                                  |
| `engine.settled` on `Sync.layerMemory` could return before a new entry had its first result                                        | It also waits until each open entry whose streams have caught up has a result or a failure                                                                      |
| `Table` ended a snapshot on any control other than `reset` and `snapshot-start`                                                    | Only `snapshot-end` ends a snapshot. An unknown control changes no rows                                                                                         |
| Optimistic and confirmed rows compared by `JSON.stringify`, so a row with the same fields in another key order counted as a change | Rows compare structurally and ignore key order                                                                                                                  |
| While a mutation waited, each replica kept every `txid` that arrived                                                               | A replica keeps a `txid` only while a pending mutation has no answer yet, or names that `txid` in its answer                                                    |

```ts
// 0.19.0: the patch moved the row's key field away from its key "n1".
optimistic: (tx, { notebook, id }) => tx.at(Notes, { notebook }).note.update(id, { id: "n2" });

// Now: move a row with delete and upsert. update throws TypeError for the patch above.
optimistic: (tx, { notebook, id }) => {
  const notes = tx.at(Notes, { notebook }).note;
  const row = notes.get(id);

  if (row !== undefined) {
    notes.delete(id);
    notes.upsert({ ...row, id: "n2" });
  }
};
```

A patch field set to `undefined` removes the field, as before. This is now documented, because `undefined` has no JSON form.

A test that waited `2 * linger` for a replica to stop can wait one `linger`. A test that read `entry.current` after `engine.settled` on `Sync.layerMemory` no longer needs a retry loop.

See [Sync engine](https://streamsy.dev/docs/sync/engine#engine-lifecycle-and-status).

### `@streamsy/sync` redesign: one breaking release

**Breaking change:** `@streamsy/sync` breaks its 0.19.0 API once, in this release. Every breaking change to sync is listed in this note, so a migration from 0.19.0 is one pass. The fixes that change no type are in the separate `@streamsy/sync` fixes note.

### Public types and exports

**Breaking change:** the second type parameter of `Sync.Mutation` is now the refusal type, and `Sync.Settled`, `Sync.Token`, `Sync.token` and `Live.Result` are removed. Each removed name is a compile error with one fix.

| 0.19.0                                                                                                            | Now                                                                                                                            |
| ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `Sync.Mutation<A, E, R>`, where `E` is the error type of `send`                                                   | `E` is the type of the `error` schema. `send` may fail with anything. `mutate` fails with `E \| Sync.MutateError`              |
| `Sync.mutation<C, E, R>(...)` with `E` as the `send` error                                                        | `E` is the `error` schema. Inference from the definition does not change, so only code that names `E` changes                  |
| `Sync.Mutation.error: Schema.Top`                                                                                 | `Schema.Schema<E>`. A `Sync.Mutation` built by hand needs an `error` schema of its refusal type                                |
| `Sync.Settled`                                                                                                    | `void`                                                                                                                         |
| `Sync.Token`, `Sync.token`                                                                                        | `Frontier.Token`, `Frontier.token` from `@streamsy/core`, which 0.19.0 already exports                                         |
| `Live.Result<Row>`                                                                                                | `Sync.Result<ReadonlyArray<Row>>`                                                                                              |
| `Result.offsets: Readonly<Record<string, string>>`                                                                | `Readonly<Record<string, InputOffset>>`, the type of `Commit.offsets`. A fake `Result` in a test needs `Offset.make` or `"-1"` |
| `Sync.Txid` was a schema only                                                                                     | `Sync.Txid` is also the type of a `Txid` confirmation                                                                          |
| `Answer`, `ArgCodecs`, `Args`, `Collections`, `ReaderView`, `Rows`, `TxParams`, `Views`, `ViewSpec` were internal | Exported as types on `Sync`, so an adapter for another UI framework can name every type in a `Sync` signature                  |

```ts
// 0.19.0
import { Sync } from "@streamsy/sync";

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid }) =>
    post(args, txid).pipe(Effect.flatMap(HttpClientResponse.schemaBodyJson(Sync.Token))),
});

// mutate's error type listed the HttpClientError of send, which it can never fail with.
const run: Effect.Effect<Sync.Settled, HttpClientError | Sync.Failure> = engine.mutate(save, args);

// Now
import { Frontier } from "@streamsy/core";
import { Sync } from "@streamsy/sync";

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid }) =>
    post(args, txid).pipe(Effect.flatMap(HttpClientResponse.schemaBodyJson(Frontier.Token))),
});

// The error is the refusal type (never here) or a Sync.MutateError class.
const run: Effect.Effect<void, Sync.MutateError> = engine.mutate(save, args);
```

### Error classes

**Breaking change:** `Sync.Failure` and its tag `"SyncFailure"` are removed. Each failure now has its own class, exported at the top level of `@streamsy/sync` and `@streamsy/sync/testing` beside `Sync`, or is a defect. Each class is a `Schema.TaggedError` with a `message` and an `isRetryable` getter:

- `SyncClosed`: the engine's scope closed.
- `SyncStreamFault { stream, reason }`: a follower ended with a typed error. `reason` is the core error that ended it: `StreamNotFound`, `StreamGone`, `InvalidReadRequest`, `NotSupported`, `DecodeFault`, `StorageFault` or `TransportFault`. `isRetryable` is `isRetryableFault(reason)`.
- `MutationOutcomeUnknown { mutation, txid, attempts, cause }`: `send` failed with an error that is not a refusal, and `retry.while` rejected it or the retries ran out. `cause` is the last error. The server may have applied the write.
- `MutationUnconfirmed { mutation, txid, streams }`: the server accepted the write, and its confirmation did not reach `streams` within `confirmTimeout`, or a stream in `streams` closed first. See "Confirmation lifecycle and `send` retry" below.

`InvalidStreamParams` from `@streamsy/core` and `ViewDataFault` from `@streamsy/views` pass through.

**Breaking change:** the engine's error types name the classes:

- `engine.entry` fails with `Sync.EntryError`, `SyncClosed | InvalidStreamParams`. It used to succeed after the engine closed, with a handle whose `key` was `""`, and to die on an argument that cannot form a stream id, such as `"a/b"`.
- `EntryHandle.results` fails with `Sync.ResultError`, `SyncClosed | SyncStreamFault | ViewDataFault`. `engine.watch` fails with both unions.
- `engine.mutate` fails with `E | Sync.MutateError`, where `Sync.MutateError` is `SyncClosed | InvalidStreamParams | SyncStreamFault | MutationOutcomeUnknown | MutationUnconfirmed`.
- `Live.Query` and `Live.Mutation` use the class unions as their Effect UI error schemas, and compare each error by reference.

**Breaking change:** a State missing from `Sync.layer`, and a confirmation token that a written replica can never confirm, are defects. Only a code change fixes them.

**Breaking change:** a mutation whose `optimistic` throws on its first run is not sent. A `tx.at` params value that cannot form a stream id fails `mutate` with `InvalidStreamParams`, and any other throw is a defect. A replay that throws still writes nothing, and the engine now logs it once for the mutation with `Effect.logError` in place of setting `lastFailure` on every replay.

**Breaking change:** when the engine closes, the open `results` streams of held entries fail with `SyncClosed`. They used to end without an error, which Effect UI treats as a defect for a query with no first result. An entry that its last holder released still ends without an error. A waiting `mutate` fails with `SyncClosed`, and later calls fail with it.

**Breaking change:** `Status.lastFailure` is a `Sync.FailureRecord { seq, at, error, query }`. `seq` is the `seq` of the commit that recorded it, so a larger `seq` is a newer failure, and `at` is in epoch milliseconds. `error` is a `SyncStreamFault`, a `MutationOutcomeUnknown`, a `MutationUnconfirmed` or a `ViewDataFault`, and `query` names the query of a `ViewDataFault`. A query's `ViewDataFault` is now recorded. A defect and a refusal are not. `Live.Status` decodes the record. The `Instrumentation.onOptimisticFailure` event has `cause`, the thrown value, in place of `failure`, and fires once for each mutation.

Each 0.19.0 `Sync.Failure` maps to a class or a defect by its `reason` text:

| 0.19.0 `reason`                                                            | Now                                                                                                                                                                               |
| -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Sync engine is closed`                                                    | `SyncClosed`. `entry` fails itself, in place of returning a handle whose `results` fail                                                                                           |
| `State <key> is missing from Sync.layer`                                   | A `RangeError` defect whose message names the State and `Sync.layer`, from `entry` or from the first run of `optimistic`                                                          |
| `Follower failed for <stream>`                                             | `SyncStreamFault { stream, reason }` for a typed error. A follower defect is a defect in the affected results and `mutate` calls, logged with `Effect.logError`, and not recorded |
| `Mutation <name> answered a token for <streams>, which ... cannot confirm` | A defect on the `mutate` caller. The rows still revert                                                                                                                            |
| `Optimistic update for mutation <name> threw`                              | First run: `InvalidStreamParams` or a defect on `mutate`, and nothing is sent. Replay: logged once, not recorded                                                                  |
| `Unknown outcome for mutation <name> after retries`                        | `MutationOutcomeUnknown { mutation, txid, attempts, cause }`                                                                                                                      |
| `Send failed for mutation <name>`, `send` died                             | A defect on the `mutate` caller                                                                                                                                                   |
| `Send failed for mutation <name>`, `send` interrupted                      | `SyncClosed`. Only the engine's close interrupts the `send` fiber                                                                                                                 |
| `Query <key> failed in its local circuit`                                  | `ViewDataFault`, passed through. A `ViewClosed` is `SyncClosed` while the engine closes and a defect otherwise. A defect stays a defect                                           |

| 0.19.0                                                                 | Now                                                                                                                    |
| ---------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `Sync.Failure`, `Schema.is(Sync.Failure)`, `failure.reason`            | `SyncClosed`, `SyncStreamFault`, `MutationOutcomeUnknown`, `MutationUnconfirmed`, matched by tag. Show `error.message` |
| `Schema.is(StreamNotFound)(failure.cause)`                             | `Schema.is(SyncStreamFault)(error) && Schema.is(StreamNotFound)(error.reason)`                                         |
| `status.lastFailure: Sync.Failure \| undefined`, compared by reference | `status.lastFailure: Sync.FailureRecord \| undefined`, compared by `seq`                                               |
| `entry` after close: a handle with `key: ""`                           | `entry` fails with `SyncClosed`                                                                                        |
| Open `results` at engine close: the stream ends                        | The stream fails with `SyncClosed`                                                                                     |
| A throwing first `optimistic` run: no rows, `send` still runs          | No rows, nothing sent, `mutate` fails                                                                                  |

```ts
// 0.19.0
import { StreamNotFound } from "@streamsy/core";
import { Sync } from "@streamsy/sync";

const readError = (failure: Sync.Failure) =>
  Schema.is(StreamNotFound)(failure.cause)
    ? `Input stream ${failure.cause.id} is missing`
    : failure.reason;

// Now
import { StreamNotFound } from "@streamsy/core";
import { Sync, SyncStreamFault } from "@streamsy/sync";

const readError = (failure: Sync.EntryError | Sync.ResultError) =>
  Schema.is(SyncStreamFault)(failure) && Schema.is(StreamNotFound)(failure.reason)
    ? `Input stream ${failure.reason.id} is missing`
    : failure.message;

const saved = engine.mutate(save, args).pipe(
  Effect.catchTags({
    MutationOutcomeUnknown: () => Effect.succeed("Could not save. Check and try again."),
    MutationUnconfirmed: () => Effect.succeed("Saved. It is not visible here yet."),
    SyncStreamFault: (fault) => Effect.succeed(fault.isRetryable ? "Try again." : "Reload."),
  }),
);
```

### Confirmation lifecycle and `send` retry

**Breaking change:** every pending mutation now ends. A mutation in state `sent` waits at most `confirmTimeout` for its confirmation, 30 seconds by default, in wall-clock time. Then its optimistic rows revert, `status.lastFailure` records the error, and `mutate` fails with `MutationUnconfirmed`. If a held stream, one that holds a segment the mutation read or wrote, is offline when the limit arrives, a new limit starts when that stream is back. A stream that closes ends the mutations that wait on it the same way, and a mutation that writes to a closed stream fails after one confirmation pass. Set `confirmTimeout: Duration.infinity` on `Sync.layer` or on a mutation to wait with no limit, as 0.19.0 did.

**Breaking change:** the engine retries only the `send` errors that the mutation's `retry.while` accepts. The default is `isRetryableFault` from `@streamsy/core`. An `HttpClientError` has no `isRetryable`, so a `send` built on `HttpClient` is no longer retried unless it passes `retry: { while: HttpClient.isTransientError }`. Any other error that is not a refusal ends the mutation at once with `MutationOutcomeUnknown` and `attempts: 1`. A refusal is never retried.

**Breaking change:** `Options.retry.send` is a `Sync.SendRetry`, `{ while?, schedule? }`. A bare `Schedule` no longer compiles.

| 0.19.0                                                              | Now                                                                                                                       |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| A mutation in state `sent` waits for its confirmation with no limit | `confirmTimeout`, default 30 seconds of wall-clock time, then `MutationUnconfirmed`. `Duration.infinity` waits            |
| A mutation on a stream that closes waits forever                    | `MutationUnconfirmed`. `StreamStatus.closed` is true, and the entries keep their final rows                               |
| Every `send` error that is not a refusal is retried 5 times         | Only the errors that `retry.while` accepts. Default `isRetryableFault`. Others fail at once with `MutationOutcomeUnknown` |
| `Options.retry.send: Schedule.Schedule<unknown>`                    | `Options.retry.send: Sync.SendRetry`, `{ while?, schedule? }`. Also `retry` on each mutation                              |
| `send(args, { txid })`                                              | `send(args, { txid, attempt })`, a `Sync.SendContext`. `attempt` is `1` for the first                                     |
| `send` resources live until the `Live.Mutation` layer closes        | Each attempt runs in its own scope. `send` may require `Scope.Scope`                                                      |
| `StreamStatus { id, offset, caughtUp }`                             | Adds `closed`                                                                                                             |
| `PendingStatus { txid, mutation, state, age }`                      | Adds `sentAt`, the epoch milliseconds of the answer                                                                       |
| `Live.Mutation({ args, error, optimistic })`                        | Also takes `retry` and `confirmTimeout`                                                                                   |

```ts
// 0.19.0
const engine = Sync.layer({
  streams,
  retry: { send: Schedule.exponential("200 millis") },
});

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  // A 400 or a body that fails to decode was posted again 5 times.
  send: (args, { txid }) => post(args, txid),
});

// Now
const engine = Sync.layer({
  streams,
  retry: { send: { schedule: Schedule.exponential("200 millis") } },
  confirmTimeout: "1 minute",
});

const save = Sync.mutation({
  name: "save-note",
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  // Retry a transport error, a timeout, and 408, 429, 500, 502, 503 and 504, with the same txid.
  retry: { while: HttpClient.isTransientError },
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
  send: (args, { txid, attempt }) => post(args, txid, attempt),
});

class SaveNote extends Live.Mutation<SaveNote>()("Notes/Save", {
  args: { id: Schema.String, text: Schema.String },
  error: Schema.Never,
  retry: { while: HttpClient.isTransientError },
  confirmTimeout: Duration.infinity,
  optimistic: (tx, { id, text }) => tx.at(Notes).note.upsert({ id, text }),
}) {}
```

### Several confirmations

**Breaking change:** a mutation that answers several confirmations now waits for every one of them. No type changes. 0.19.0 confirmed early: with several `Sync.Txid` values the first change that carried any one of them confirmed the write, and a token whose stream had no frontier row on the replica was skipped. Now a mutation is confirmable when each confirmation is reached on one or more of the replicas it read or wrote, and a written replica's rows stay optimistic until then and until that replica reached one or more of the confirmations. A confirmation that no replica of the mutation can reach now ends in `MutationUnconfirmed` after `confirmTimeout`. A server must answer only tokens for streams that the client can observe.

A mutation whose `optimistic` reads and writes no stream holds no segment, so it confirms at once when `send` answers, whatever the answer, as in 0.19.0.

| 0.19.0                                                                                       | Now                                                                                                                   |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Answer `[Txid a, Txid b]`: the change with `a` confirms, and the optimistic row for `b` goes | The mutation stays pending with both rows shown until the change with `b` arrives                                     |
| Two tokens over two replicas: each replica drops its rows when its own token is reached      | Each replica keeps its rows until both tokens are reached. The overlay row masks an identical confirmed row meanwhile |
| A token for a stream that no replica of the mutation knows is skipped                        | The mutation waits for it and ends in `MutationUnconfirmed` after `confirmTimeout`                                    |
| A segment that was only read drops at the answer                                             | It drops when the mutation is confirmable                                                                             |
| One token or one `Txid`                                                                      | Unchanged                                                                                                             |

```ts
const move = Sync.mutation({
  name: "move-card",
  args: { card: Schema.String, from: Schema.String, to: Schema.String },
  error: Schema.Never,
  optimistic: (tx, { card, from, to }) => {
    tx.at(Board, { board: from }).card.delete(card);
    tx.at(Board, { board: to }).card.upsert({ id: card, board: to });
  },
  // 0.19.0 confirmed when the first of these changes arrived. Now it waits for both.
  send: (args, { txid }) =>
    post(args, txid).pipe(
      Effect.as([Sync.Txid.make({ txid: `${txid}:from` }), Sync.Txid.make({ txid: `${txid}:to` })]),
    ),
});
```

### Scoped `entry`, `settled` and status

**Breaking change:** `engine.entry` now acquires the entry in the caller's scope, and its type requires `Scope.Scope`. The scope's finalizer releases the entry, once. `EntryHandle.release` is removed. `engine.watch` is `entry` and its `results` as one stream, and holds the entry for the stream's scope, as before.

**Breaking change:** `engine.settled` is removed from `Sync.Engine`. Tests import `Sync` from `@streamsy/sync/testing` and run `yield* Sync.settled`. It needs the new `Sync.MemoryHost` service, which only `Sync.layerMemory` and `Live.layerMemory` provide, so it does not compile against `Sync.layer`. A test on `Sync.layer` that waited for "no transition running" takes an element of `engine.statusChanges`.

**Breaking change:** `PendingStatus.age` is removed. `PendingStatus.startedAt` is the epoch milliseconds when `mutate` started, so a status no longer changes with the clock, and two reads of `engine.status` between commits are equal. Compute the age from `startedAt`.

**Breaking change:** `StreamStatus` gains `online` and `failure`. A test fake that builds a `StreamStatus` needs them. `Status.online` is true when every stream is online.

`engine.statusChanges` is new. It emits the current status, then each status that differs from the last, and subscribes under the transition lock, so it misses no change. `Live.Status` uses it, and `Live.Query` uses `engine.watch`.

| 0.19.0                                                       | Now                                                                                                           |
| ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| `engine.entry(query, args): Effect<EntryHandle, EntryError>` | `Effect<EntryHandle, EntryError, Scope.Scope>`. Closing the scope releases the entry                          |
| `EntryHandle { key, results, current, release }`             | `EntryHandle { key, results, current }`                                                                       |
| `yield* engine.settled`                                      | `yield* Sync.settled`, with `Sync` from `@streamsy/sync/testing`, on `Sync.layerMemory` or `Live.layerMemory` |
| `Sync.layerMemory` provides `Engine` and the State services  | Also `Sync.MemoryHost`. `Live.layerMemory` too                                                                |
| `PendingStatus.age`, milliseconds since the start            | `PendingStatus.startedAt`, epoch milliseconds. Age is `now - startedAt`                                       |
| `StreamStatus { id, offset, caughtUp, closed }`              | Adds `online` and `failure: SyncStreamFault \| undefined`                                                     |
| `engine.status`, then `engine.commits`, to follow the status | `engine.statusChanges`                                                                                        |

```ts
// 0.19.0
const handle = yield * engine.entry(listNotes, { notebook });
const rows = yield * Stream.runHead(handle.results);
yield * handle.release;

// in a test
yield * engine.settled;

// Now: the scope holds the entry.
const rows =
  yield *
  Effect.scoped(
    Effect.flatMap(engine.entry(listNotes, { notebook }), (handle) =>
      Stream.runHead(handle.results),
    ),
  );

// Outside Effect, make a scope and close it on unmount.
const scope = Scope.makeUnsafe();
const handle = await runtime.runPromise(
  Scope.provide(engine.entry(listNotes, { notebook }), scope),
);
await runtime.runPromise(Scope.close(scope, Exit.void));

// in a test, with Sync from "@streamsy/sync/testing"
yield * Sync.settled;
```

See [`@streamsy/sync` reference](https://streamsy.dev/docs/reference/sync) and [Errors](https://streamsy.dev/docs/sync/engine#errors).

### `Live.adapter` over an existing engine

This adds an export and breaks nothing. `Live.adapter({ queries })` provides `Live.Status` and the registered `Live.Query` services over a `Sync.Engine` that already exists. `Live.layer` and `Live.layerMemory` are built on it.

| 0.19.0                                                               | Now                                                                                       |
| -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `Live.layer` builds its own engine. No export takes one              | `Live.adapter({ queries })`: `Layer<Live.Status \| Live.Provided<Q>, never, Sync.Engine>` |
| Headless code reaches the Effect UI engine only through `Live.layer` | Build `Sync.layer` once, and provide `Live.adapter` over it                               |

```ts
// Now: one engine for headless code and Effect UI.
const engine = Sync.layer({ streams }).pipe(
  Layer.provide(RemoteStreams.layer(streams, { baseUrl })),
);

const live = Live.adapter({ queries: [ListNotes] }).pipe(Layer.provideMerge(engine));
```

See [Over an existing engine](https://streamsy.dev/docs/sync/effect-ui#over-an-existing-engine-liveadapter).

### Share declarations between headless code and Effect UI

This adds two forms and breaks nothing. `Live.Query` and `Live.Mutation` wrap values from `Sync.query` and `Sync.mutation`, so an app declares a query or a mutation once and uses it from headless code and from Effect UI. To make that possible, `Sync.query` and `Sync.mutation` now return their interfaces intersected with the precise `args` and `error` types. `Sync.Query` and `Sync.Mutation` do not change, and each returned value is still assignable to them.

| 0.19.0                                                                        | Now                                                                                                                            |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `Live.Query` takes `{ args, view }` or `{ args, views }`                      | Also `{ query, idleTimeToLive? }`, where `query` is a `Sync.query` value                                                       |
| `Live.Mutation` takes `{ args, error, optimistic }` and needs `toLayer(send)` | Also `{ mutation }`, where `mutation` is a `Sync.mutation` value. `toLayer()` uses its `send`, and `toLayer(send)` replaces it |
| `Live.Mutation` requires `args`                                               | A `Sync.mutation` without `args` gives a Command with no arguments                                                             |
| `Sync.query(...)` returns `Sync.Query<A, B>`                                  | `Sync.Query<A, B> & { readonly args: C }`, where `C` is the codecs you passed                                                  |
| `Sync.mutation(...)` returns `Sync.Mutation<A, E, R>`                         | `Sync.Mutation<A, E, R> & { readonly args?: C; readonly error: S }`, where `S` is the refusal schema you passed                |

```ts
// Now: declare once.
const listNotes = Sync.query({
  name: "Notes/list",
  args: Notes.paramCodecs,
  view: View.from(Notes, "note"),
});
const saveNote = Sync.mutation({ name: "Notes/save", args, error: Schema.Never, optimistic, send });

// Headless code.
const rows = engine.watch(listNotes, { notebook: "n1" });

// Effect UI wraps the same values.
class ListNotes extends Live.Query<ListNotes>()("Notes/List", { query: listNotes }) {}

class SaveNote extends Live.Mutation<SaveNote>()("Notes/Save", { mutation: saveNote }) {
  static readonly layer = this.toLayer();
}
```

A test that pins the result of `Sync.mutation(...)` or `Sync.query(...)` with an exact type equality, such as `expectTypeOf(save).toEqualTypeOf<Sync.Mutation<A>>()`, now sees the intersection. Compare with `toExtend` instead. See [Share declarations with headless code](https://streamsy.dev/docs/sync/effect-ui#share-declarations-with-headless-code).

## @streamsy/projection@0.19.0

### `objectHandlers` rejects an `AlarmSlot` in `layer`

**Breaking change (types only):** in `@streamsy/alchemy/cloudflare`, `objectHandlers` no longer accepts a `layer` that provides `AlarmSlot`. That was the 0.17 way to run exclusive mode, with `alarmSlotLayer`. Since 0.18 the host's callback slot replaces it, so the object ran in shared mode without notice. Now it is a compile error:

```text
Property '"Pass AlarmSlot as the alarm option, not in layer"' is missing in type 'Layer<AlarmSlot | ...>'
```

```ts
// 0.17 form: compiled, but ran in shared mode
Host.objectHandlers({
  app,
  layer: Layer.mergeAll(DurableObjectStorage.layer(streams, options), AlarmSlot.native(storage)),
});

// Now
Host.objectHandlers({
  app,
  layer: DurableObjectStorage.layer(streams, options),
  alarm: AlarmSlot.native(storage),
});
```

The check reads the type of `layer` that TypeScript infers, so a call that passes explicit type arguments to `objectHandlers` skips it. Runtime behaviour does not change.

See [`Alchemy.objectHandlers`](https://streamsy.dev/docs/reference/alchemy/cloudflare#alchemyobjecthandlers) and [Alarms](https://streamsy.dev/docs/servers/cloudflare/alarms).

### `DurableState.changes` takes a `txid` and writes no `offset` header

**Breaking change:** `DurableState.changes` writes only the headers of the State protocol and of the upstream `@durable-streams/state` client. The `offset` option is replaced by `txid`, which is written verbatim as the `txid` of every change in the batch that has no `txid` of its own.

| 0.18.0                                                             | Now                                                                    |
| ------------------------------------------------------------------ | ---------------------------------------------------------------------- |
| `changes(source, entries, { offset })`, with `offset: StartOffset` | `changes(source, entries, { txid })`, with `txid: string`              |
| The default `txid` of each change is `<offset>:<index>`            | The default `txid` of each change is the option value, with no suffix  |
| Each change gets `headers.offset` set to the option                | No `headers.offset`                                                    |
| A control without its own `offset` gets the option as `offset`     | A control passes through unchanged and does not count toward any index |
| `upsert` and `remove` accept `headers.from`                        | `from` is gone from `ChangeHeaders` and `EventHeaders`                 |

The default `txid` values change. 0.18 wrote `<offset>:<index>`, so each change in a batch had its own `txid`. Now every change of the batch shares one `txid`, which matches the State protocol's meaning of a transaction id, and a reader can wait for the whole batch with `awaitTxId(txid)`. A stream written by both versions holds both shapes. `txid` is opaque in the protocol, so stored events need no migration. Code that parsed the `:<index>` suffix, or relied on each change having a unique `txid`, must change: tell the changes of a batch apart by `type` and `key`.

A change that passes its own `txid` keeps it. `txid: ""` counts as omitted and writes no `txid`.

```ts
// 0.18.0
DurableState.changes(Workspaces, changes, { offset: offsets.input });

// Now
DurableState.changes(Workspaces, changes, { txid: offsets.input });
```

Code that read `headers.offset` on a change to find its source position reads `headers.txid` instead. Old events still decode: a read keeps `headers.offset`, which the upstream client defines as the event's own stream offset, and drops `headers.from`. `operation: "upsert"` stays. It is an extension of the upstream client, absent from the State protocol text.

In `@streamsy/postgres-cdc`, change and control events carry no `headers.offset`. Snapshot rows and frontier rows carry the append's `Stream-Seq` as their whole `txid`, in place of `<Stream-Seq>:<index>`. Live changes carry the transaction xid as `txid`, as before.

See [`DurableState.changes`](https://streamsy.dev/docs/reference/core/durable-state#durablestatechanges) and [Wire format and redelivery](https://streamsy.dev/docs/reference/postgres-cdc#wire-format-and-redelivery).

### The frontier exports move to a `Frontier` namespace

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

### `Offset.compare`, `Offset.is` and a core `InputOffset`

**Breaking change:** the offset helpers move onto `Offset`, and the `Offset | "-1"` union has one name in `@streamsy/core`. There are no aliases, so each old name is a compile error with one fix.

| 0.18.0                                                    | Now                                                 |
| --------------------------------------------------------- | --------------------------------------------------- |
| `import { compare } from "@streamsy/core"`                | `Offset.compare`                                    |
| `Schema.is(Offset)`                                       | `Offset.is` (the schema check still works)          |
| `import type { InputOffset } from "@streamsy/projection"` | `import type { InputOffset } from "@streamsy/core"` |
| `Sync.ReplicaOffset` from `@streamsy/sync`                | `InputOffset` from `@streamsy/core`                 |

```ts
// 0.18.0
import { compare, type Offset } from "@streamsy/core";
import type { InputOffset } from "@streamsy/projection";

const reached = (applied: InputOffset, awaited: Offset) =>
  applied !== "-1" && compare(applied, awaited) >= 0;

// Now
import { type InputOffset, Offset } from "@streamsy/core";

const reached = (applied: InputOffset, awaited: Offset) =>
  applied !== "-1" && Offset.compare(applied, awaited) >= 0;
```

`Offset` is still the same branded schema, so `Schema.decodeUnknownEffect(Offset)`, `Offset.make` and its use inside other schemas do not change. `InputOffset` is also a schema: it decodes `"-1"` or any `Offset`. `ZERO_OFFSET` keeps its name.

See [Ids and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets#offsetcompare).

### `rule` is now `Placement.rule`

**Breaking change:** the bare `rule` export of `@streamsy/cloudflare` and `@streamsy/cloudflare/portable` moves onto the `Placement` object, beside the `byRoute` that takes its result. There is no alias.

```ts
// 0.18.0
import { Placement, rule } from "@streamsy/cloudflare";

const placement = Placement.byRoute([rule({ stream: Files, owner: ({ folderId }) => folderId })]);

// Now
import { Placement } from "@streamsy/cloudflare";

const placement = Placement.byRoute([
  Placement.rule({ stream: Files, owner: ({ folderId }) => folderId }),
]);
```

The rule's typing does not change. See [`Cloudflare.Placement`](https://streamsy.dev/docs/reference/cloudflare#cloudflareplacement).

### The frontier helpers leave the `@streamsy/projection` root

**Breaking change:** `isFrontierCollection`, `unitFrontiers` and `validateFrontier` are no longer exported from the root of `@streamsy/projection`. They were never documented. `@streamsy/views` uses them, so they move to a new `@streamsy/projection/internal` entry, which is not public API and can change in any release.

```ts
// 0.18.0
import { isFrontierCollection } from "@streamsy/projection";

// Now: no public replacement. The internal entry can change in any release.
import { isFrontierCollection } from "@streamsy/projection/internal";
```

To publish frontier rows from a projection, use the `frontier` option or `Projection.frontier`. See [Publish a frontier](https://streamsy.dev/docs/projections/frontier).

### `RemoteStreams` capabilities default to on

**Breaking change:** `capabilities.expectedOffset` and `capabilities.producer` on `RemoteStreams.layer` and `RemoteStreams.layerProtocol` now default to `true`. The expected server is a Streamsy server, which enforces both. An append with `expectedOffset` or `producer` now sends its headers unless the matching flag is `false`.

A caller that relied on the old default against a third-party Durable Streams server now sends the headers. Such a server can ignore them and accept a fenced append without the fence. To keep the old behavior, set both flags to `false`:

```ts
RemoteStreams.layer(group, { baseUrl, capabilities: { expectedOffset: false, producer: false } });
```

Against a Streamsy server, remove `capabilities: { expectedOffset: true, producer: true }`. It is now the default.

When a flag is `false`, the append still fails with `NotSupported` before any request. The error now names the flag, for example `Stream orders does not support producer. capabilities.producer is false on RemoteStreams. Remove it or set it to true when the server enforces it`. `NotSupported` in `@streamsy/core` has a new optional `hint` field that holds this text. `feature` and the wire header do not change.

`ObjectStreams.layer` in `@streamsy/cloudflare` no longer sets `capabilities`. It keeps the default, with both flags on, as before.

See [Connect to a remote server](https://streamsy.dev/docs/servers/remote#capabilities).

### The service of a singleton stream holds its handle as `singleton`

**Breaking change:** `yield* Notes` on a singleton stream class no longer returns the stream handle. It returns a `Streamsy.StreamSingleton`, which has `owner`, `wire` and `singleton`. `singleton` is the `StreamHandle`. Add `.singleton` where you use the service as a handle. There is no alias.

| 0.18.0                                     | Now                                                        |
| ------------------------------------------ | ---------------------------------------------------------- |
| `const notes = yield* Notes`               | `const notes = (yield* Notes).singleton`                   |
| `Effect.flatMap(Notes, (n) => n.create())` | `Effect.flatMap(Notes, (n) => n.singleton.create())`       |
| `Streamsy.awaitFrontier(yield* Wake, ...)` | `Streamsy.awaitFrontier((yield* Wake).singleton, ...)`     |
| `Layer.succeed(Notes, handle)` in a test   | `Layer.succeed(Notes, { owner, wire, singleton: handle })` |

The service of a stream with params does not change: `(yield* Drafts).at(params)` gives the handle. Both services now name the handle the same way, with `singleton` or `at(params)`. `Streamsy.StreamSingleton` is exported from `@streamsy/core`, and `Streamsy.StreamService` selects it for a template without a `:name`.

See [Stream handles](https://streamsy.dev/docs/streams/declare#stream-handles) and [`Streamsy.StreamSingleton`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamsingleton).

### A stream class has one address static, `address`

**Breaking change:** the class statics `at`, `resolve` and `singleton` are removed from stream classes. Use `address`. There are no aliases.

| 0.18.0                   | Now                                                                                   |
| ------------------------ | ------------------------------------------------------------------------------------- |
| `Drafts.at(params)`      | `Drafts.address(params)`                                                              |
| `Notes.singleton`        | `Notes.address()`                                                                     |
| `Drafts.resolve(params)` | `(yield* Drafts).at(params).address`, an Effect that fails with `InvalidStreamParams` |
| `typeof Drafts.at`       | `typeof Drafts.address`                                                               |

`address(params)` returns the address with the service key, which `Http.read`, `DurableState.changes`, `Streamsy.token` and projection inputs read. It throws a `RangeError` whose `cause` is the `InvalidStreamParams` when a param cannot form a stream id. On a singleton stream, `address()` takes no params and returns one cached object. `address({})` still compiles there.

The route's own `address`, which returned the address without the service key, is replaced on the class by this one. Code that called `Notes.address({})` now gets the keyed address, which is a subtype of the old result.

`StreamHandle.address` now has the type of the class's `address`, so the handle of a State stream keeps its `collections`. `StreamHandle`, `ForkableStreamHandle`, `StreamFamily`, `StreamSingleton` and `StreamService` take the address type as a new last type parameter, with the plain `StreamAddress` as its default.

Projections, State tables, view circuits and `View.live` keep `singleton` and `at(params)`. On the stream service, `(yield* Notes).singleton` and `(yield* Drafts).at(params)` give handles. On the class, `address` gives addresses.

See [Templates and addresses](https://streamsy.dev/docs/streams/declare#templates-and-addresses) and [`Streamsy.Class`](https://streamsy.dev/docs/reference/core/streamsy).

### A stream that must share the projection's storage owner needs `Streamsy.Owned`

**Breaking change (types only):** three projection wirings work only when a stream is on the projection's own storage owner. They now require a new marker type, `Streamsy.Owned<S>`, for that stream, so a wrong wiring is a compile error where it used to fail at run time:

| Wiring                                                                                   | Requires                     | Before                                    |
| ---------------------------------------------------------------------------------------- | ---------------------------- | ----------------------------------------- |
| A named output or the frontier stream of a `transaction: true` projection or State table | `Streamsy.Owned<S>` for each | Defect at `Projection.attach` layer build |
| A routed output of `Projection.process`                                                  | `Streamsy.Owned<S>`          | Defect in the first unit that opens it    |
| A trigger of `ProjectionWakeup.attach`                                                   | `Streamsy.Owned<S>` for each | `RangeError` at attach                    |

`Owned` has no runtime value. `Streamsy.Host<G>`, the output type of every local storage layer (`MemoryStorage.layer`, `BunStorage.layer`, `SqlStorage.layer`, `DurableObjectStorage.layer`), now includes `Streamsy.Owned<S>` for each stream of the group. `RemoteStreams.layer`, `Protocol.bind` and Cloudflare object links give none. Code that wires these streams through a local storage layer compiles unchanged. `Projection.attach` triggers need no marker.

What you may need to change:

- A context type that you list by hand, for example `Effect.context<StorageOwner | Workspaces>()` that you later provide to a transactional projection, needs `Streamsy.Owned<Workspaces>` too.
- A layer that binds streams with `Protocol.bind` over a local storage layer gives no markers. Use the storage layer's own `layer(group)`, such as `BunStorage.layer(group, options)`, in place of `layerProtocol` and `Protocol.bind`.
- A test that binds streams by hand over a local owner can add the markers with the new `asOwned(layer)` from `@streamsy/core/testing`.
- A type annotation that spells out `Streamsy.Host<G>` for a remote layer now fails. Use `Streamsy.Services<G>`.

The runtime checks stay. The types cannot reject `Layer.merge` of two local hosts, which gives one `StorageOwner` and the markers of both, so the projection still checks each stream's owner and dies with the same messages.

See [`Streamsy.Owned`](https://streamsy.dev/docs/reference/core/streamsy#streamsyowned).

## @streamsy/projection@0.18.0

### HTTP package and @streamsy/serve removal

#### Remove `@streamsy/serve` and move HTTP to `@streamsy/http`

`@streamsy/http` is a new package for every HTTP part of Streamsy: the protocol routes, the single-stream routes from `@streamsy/serve`, the draining server runner, the Bun, Node and Deno listeners, and the remote client. `@streamsy/core` no longer imports `effect/http`.

**Breaking change:** `@streamsy/serve` is removed. 0.17.0 is its last release, and it will be deprecated on npm. Its exports move to `@streamsy/http`, `@streamsy/cloudflare`, `@streamsy/alchemy` and `@streamsy/storage/deno`, and its contract protocol is deleted. Remove `@streamsy/serve` from your `package.json` and install the packages that replace the imports you use.

**Breaking change:** `@streamsy/core` no longer exports `Http`, and its `@streamsy/core/http` and `@streamsy/core/remote` entry points are removed. `routes` is removed from `@streamsy/core/protocol`. Install `@streamsy/http` and change the imports.

**Breaking change:** The host parts of `Http` move to the new `@streamsy/http/adapter` entry point, with each name at the top level: `app`, `routes`, `securityHeaders`, `HttpOptions`, `streamPath`, `checkReadOptions`, `ShutdownSignal`, `layerShutdownSignal`, `ShutdownSignalService`, the live socket helpers (`LIVE_SOCKET_PROTOCOL`, `LIVE_PING`, `LIVE_PONG`, `LiveCloseCode`, `openFrame`, `controlFrame`, `nextCursor`, `closeCodeForStatus`, `isLiveUpgrade`, `upgradeRequired` and their types) and `HttpLiveMode`. `Http` keeps `routes`, `RoutesOptions`, `Access`, `read`, `ReadOptions` and `securityHeaders` (with `Http.read` changed as described below).

**Breaking change:** The `Serve` namespace of `@streamsy/serve` merges into `Http` from `@streamsy/http`. `Serve.route` becomes `Http.get` (because `Http.route` beside `Http.routes` would differ by one letter) and `Serve.layer` / `Serve.LayerOptions` become `Http.serve` / `Http.ServeOptions` (after the `HttpRouter.serve` that it wraps with the drain). `Serve.mount`, `Serve.params`, `Serve.value`, `Serve.teardown`, `Serve.ValueOptions` and `Serve.InvalidParams` move onto `Http` with the same names. The trace span names of the routes change from `Serve.*` to `Http.*`.

**Breaking change:** The Bun, Node and Deno listeners move from `@streamsy/serve/bun`, `/node` and `/deno` to `@streamsy/http/bun`, `/node` and `/deno`. `@effect/platform-bun`, `@effect/platform-node` and `@effect/platform-deno` are optional peer dependencies of `@streamsy/http`, as they were of `@streamsy/serve`.

**Breaking change:** `nodeSqliteCompat` moves from `@streamsy/serve/deno` to the new `@streamsy/storage/deno` entry point, beside the storage that opens the database. It behaves as before. `@streamsy/http/deno` exports only the Deno listener, its options and its defaults. The root of `@streamsy/storage` still never loads `node:sqlite`.

From a Streamsy checkout, run `bun scripts/codemods/0.18-http.ts <path>` to rewrite the HTTP imports, `Serve.x` to `Http.x`, `Serve.stream`/`Serve.state` to `Http.read`, and `nodeSqliteCompat` to `@streamsy/storage/deno`. It adds `@streamsy/http` (and `@streamsy/storage` when rewriting `nodeSqliteCompat`) to `package.json`, and removes `@streamsy/serve` once nothing in that folder imports `@streamsy/serve` or `@streamsy/serve/contract` (it does not rewrite `@streamsy/serve/cloudflare` or `@streamsy/serve/alchemy`, so migrate those imports too). It prints a warning for each spot it cannot rewrite.

| Before                                                                      | After                                                                                                            |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `"@streamsy/serve": "^0.17.0"` in `dependencies`                            | `"@streamsy/http"`, `"@streamsy/cloudflare"` or `"@streamsy/alchemy"` at `^0.18.0`                               |
| `bun add @streamsy/core`, for HTTP routes or the remote client              | `bun add @streamsy/http @streamsy/core`                                                                          |
| `import { Http } from "@streamsy/core"`                                     | `import { Http } from "@streamsy/http"`                                                                          |
| `import { Serve } from "@streamsy/serve"`                                   | `import { Http } from "@streamsy/http"`                                                                          |
| `import { RemoteStreams } from "@streamsy/core/remote"`                     | `import { RemoteStreams } from "@streamsy/http"`                                                                 |
| `import { routes } from "@streamsy/core/protocol"`                          | `import { routes } from "@streamsy/http/adapter"`                                                                |
| `import { ShutdownSignal, streamPath } from "@streamsy/core/http"`          | `import { ShutdownSignal, streamPath } from "@streamsy/http/adapter"`                                            |
| `Http.app`, `Http.ShutdownSignal`, `Http.layerShutdownSignal`               | `app`, `ShutdownSignal`, `layerShutdownSignal` from `@streamsy/http/adapter`                                     |
| `Http.openFrame`, `Http.LiveCloseCode` and the other live frame helpers     | The same names from `@streamsy/http/adapter`                                                                     |
| `Serve.mount`, `Serve.params`, `Serve.value`, `Serve.teardown`              | `Http.mount`, `Http.params`, `Http.value`, `Http.teardown`                                                       |
| `Serve.route(path, handler)`                                                | `Http.get(path, handler)`                                                                                        |
| `Serve.layer(routes, options)`, `Serve.LayerOptions`                        | `Http.serve(routes, options)`, `Http.ServeOptions`                                                               |
| `Serve.InvalidParams`, `Serve.ValueOptions`                                 | `Http.InvalidParams`, `Http.ValueOptions`                                                                        |
| `Http.routes`, `Http.securityHeaders`                                       | Unchanged, from `@streamsy/http`                                                                                 |
| `import { listener } from "@streamsy/serve/bun"` (or `/node`, `/deno`)      | `import { listener } from "@streamsy/http/bun"` (or `/node`, `/deno`)                                            |
| `import { listener, nodeSqliteCompat } from "@streamsy/serve/deno"`         | `import { listener } from "@streamsy/http/deno"` and `import { nodeSqliteCompat } from "@streamsy/storage/deno"` |
| `Deno.nodeSqliteCompat`, for `import * as Deno from "@streamsy/serve/deno"` | `nodeSqliteCompat` from `@streamsy/storage/deno`                                                                 |

See [Expose streams over HTTP](https://streamsy.dev/docs/servers/http), [`Http` reference](https://streamsy.dev/docs/reference/http/http) and [Deno reference](https://streamsy.dev/docs/reference/http/deno).

#### Delete the contract protocol and merge `Serve.stream` and `Serve.state` into `Http.read`

**Breaking change:** The contract fingerprint protocol is deleted. `Http.mount`, `Http.read` and `Http.value` no longer send the `x-streamsy-*-contract` and `x-streamsy-*-version` headers, and no longer check them on a request. The `contract` option, the five error classes `ProtocolVersionUnsupported`, `ResumeRejected`, `ContractChanged`, `TransportUnavailable` and `WireEncodeFailed`, the `ServeError` union, `PublicErrorSchema`, and the `@streamsy/serve/contract` subpath are deleted. No client in the repository read them. To tell clients that a route's meaning changed, put a version or the projection generation in its URL. `Http.value` keeps its ETag, so a changed value still invalidates a cached one.

**Breaking change:** `Serve.stream(address)` and `Serve.state(address)` merge into `Http.read(address, options?)`, with `Http.ReadOptions` in place of `Serve.ReadOptions`. Without the fingerprint the two were the same read. `Http.read` answers every read failure itself, as `Http.routes` answers it, so its error type is `never`. The `Http.read(id, options)` of 0.17, which read an already resolved id and required `StreamsReader`, becomes internal. Read by address with the new `Http.read`, or serve the protocol with `Http.routes`.

`Http.InvalidParams` stays, and a bad path param still answers 400 with a JSON body.

What changes on the wire for `mount` and `read` routes:

| Case                                                         | Before                                                                  | After                                |
| ------------------------------------------------------------ | ----------------------------------------------------------------------- | ------------------------------------ |
| Every response                                               | Carries `x-streamsy-*-contract` and `x-streamsy-*-version`              | Durable Streams headers only         |
| Request with a stale fingerprint or another version          | 409 `ResumeRejected`, `ContractChanged` or `ProtocolVersionUnsupported` | No such check                        |
| `GET` at an offset on an absent or removed stream            | 409 `ResumeRejected`, `history-unavailable`                             | 404 or 410, as `Http.routes` answers |
| Invalid offset                                               | 409 `ResumeRejected`, `invalid-offset`                                  | 400, as `Http.routes` answers        |
| `x-streamsy-state-reset: snapshot`                           | 400                                                                     | Header ignored                       |
| Storage failure                                              | 503 JSON `TransportUnavailable`                                         | 500, as `Http.routes` answers        |
| `Http.value` result that cannot be encoded                   | 500 JSON `WireEncodeFailed`                                             | 500 with a text body                 |
| The `contract` option on `mount`, `stream`, `state`, `value` | Changes the fingerprint                                                 | Removed                              |

| Before                                                                                                                            | After                                             |
| --------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `Serve.stream(address, options)`, `Serve.state(address, options)`, `Serve.ReadOptions`                                            | `Http.read(address, options)`, `Http.ReadOptions` |
| `Serve.mount(Stream, path, { contract })`, `Serve.value(s, e, { contract })`                                                      | Drop `contract`. Put a version in the URL         |
| `Http.read(id, options)` with `StreamsReader`                                                                                     | `Http.read(address, options)`, or `Http.routes`   |
| `Serve.ResumeRejected`, `ContractChanged`, `ProtocolVersionUnsupported`, `TransportUnavailable`, `WireEncodeFailed`, `ServeError` | Deleted. Read the response status                 |
| `PublicErrorSchema`, `@streamsy/serve/contract`                                                                                   | Deleted                                           |
| `headers: { "x-streamsy-state-version": "1" }` in a browser client                                                                | Drop the header                                   |

### Cloudflare, Alchemy and alarms

#### Move the Cloudflare host to `@streamsy/cloudflare` and the Alchemy adapter to `@streamsy/alchemy`

**Breaking change:** `@streamsy/serve/cloudflare` is removed. Its exports move to the new `@streamsy/cloudflare` package. Install `@streamsy/cloudflare` and change the import path. One export is also renamed: `alarmSlotLayer` becomes `AlarmSlot.native`, as described below.

**Breaking change:** `@streamsy/serve/alchemy` is removed. The Alchemy adapter moves to `@streamsy/alchemy/cloudflare` in the new `@streamsy/alchemy` package, which has no root entry. It exports only `router`, `objectFetch`, `objectHandlers` and `ObjectHandlers`. It no longer re-exports `Wakeup`, `Wakeups`, `alarmSlotLayer`, `Placement`, `rule`, `ObjectStreams`, `ObjectLink` or their types. Import those from `@streamsy/cloudflare/portable`, described below, with `alarmSlotLayer` renamed to `AlarmSlot.native`.

`@streamsy/alchemy` names `alchemy` and `@alchemy.run/cloudflare` as required peer dependencies at exactly `2.0.0-beta.87`. `@streamsy/cloudflare` does not name them.

The Effect service keys of the Cloudflare host change from `@streamsy/serve/cloudflare/...` to `@streamsy/cloudflare/...`, for example `@streamsy/cloudflare/AlarmSlot` and `@streamsy/cloudflare/Wakeups`. They exist only in memory, so no stored data changes.

`@streamsy/cloudflare/portable` is a new entry point. It exports everything in the `@streamsy/cloudflare` root except `StreamsyObject` and its types, and it does not load `cloudflare:workers`. Alchemy imports the Worker module in Node when it plans or deploys a stack, and the root fails to load there. In an Alchemy stack, import `Placement`, `rule`, `Wakeup`, `Wakeups`, `AlarmSlot`, `ObjectStreams`, `ObjectLink` and their types from `@streamsy/cloudflare/portable`.

`@streamsy/cloudflare/host` is a new entry point for host authors. It exports the object runtime that `StreamsyObject.make` and the Alchemy adapter share: `acquireObject`, `providedApp`, `unavailable`, `ObjectApp`, `withLinks`, `isReserved`, `resolvePlacement`, `Placement`, `objectTransportError` and `AlarmSlot`. It does not load `cloudflare:workers`.

| Before                                                                 | After                                                                                                        |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `import { StreamsyObject, router } from "@streamsy/serve/cloudflare"`  | `import { StreamsyObject, router } from "@streamsy/cloudflare"`                                              |
| `import * as Host from "@streamsy/serve/alchemy"`                      | `import * as Host from "@streamsy/alchemy/cloudflare"`                                                       |
| `Host.router`, `Host.objectFetch`, `Host.objectHandlers`               | Unchanged, from `@streamsy/alchemy/cloudflare`                                                               |
| `Host.Placement`, `Host.rule`                                          | `Placement`, `rule` from `@streamsy/cloudflare/portable`                                                     |
| `Host.Wakeup`, `Host.Wakeups`, `Host.ObjectStreams`, `Host.ObjectLink` | `Wakeup`, `Wakeups`, `ObjectStreams`, `ObjectLink` from `@streamsy/cloudflare/portable`                      |
| `bun add @streamsy/serve`, for a Cloudflare host                       | `bun add @streamsy/cloudflare`                                                                               |
| `bun add @streamsy/serve alchemy @alchemy.run/cloudflare`, for Alchemy | `bun add @streamsy/alchemy @streamsy/cloudflare alchemy@2.0.0-beta.87 @alchemy.run/cloudflare@2.0.0-beta.87` |

See [Cloudflare reference](https://streamsy.dev/docs/reference/cloudflare) and [Alchemy reference](https://streamsy.dev/docs/reference/alchemy/cloudflare).

#### Export the alarm scheduler from `@streamsy/cloudflare`

**Breaking change:** `alarmSlotLayer(storage)` is removed. Use `AlarmSlot.native(storage)`. There is no alias. `AlarmSlot` is exported from the `@streamsy/cloudflare` root, `@streamsy/cloudflare/portable` and `@streamsy/cloudflare/host`. In an Alchemy object, delete the call or move it to the new `alarm` option, as described below.

`AlarmSlot.native` takes an `AlarmStorage`, a structural type with `getAlarm`, `setAlarm` and `deleteAlarm`. `state.storage` satisfies it, and the signature names no `@cloudflare/workers-types` type.

`Wakeups.make(wakeups)` is new. It runs the given wakeups over the `AlarmSlot` in context and returns `{ alarm, wakeups }`, so a hand-written Durable Object class can run app wakeups without `StreamsyObject`. It adds no built-in wakeup. `StreamsyObject.make` and `objectHandlers` still add `streamsy/expiry` themselves. The `streamsy/` wakeup name prefix is reserved for Streamsy.

In an object that runs wakeups, the scheduler is the only writer of the alarm. Raw `setAlarm` and `deleteAlarm` are not supported there. Put deadline work into a `Wakeup`, and keep jobs with a payload in a table that one wakeup drives. See [Schedule work with alarms](https://streamsy.dev/docs/servers/cloudflare/alarms).

| Before                                                        | After                                                                                                              |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `import { alarmSlotLayer } from "@streamsy/serve/cloudflare"` | `import { AlarmSlot } from "@streamsy/cloudflare"`, or `/portable` in an Alchemy stack                             |
| No scheduler for a hand-written Durable Object class          | `Wakeups.make([...]).pipe(Effect.provide(AlarmSlot.native(ctx.storage)))`, then `alarm` from the class's `alarm()` |

#### Alchemy objects share their alarm with Alchemy callbacks

**Breaking change:** `objectHandlers` from `@streamsy/alchemy/cloudflare` now books the object's wakeups through one Alchemy callback named `streamsy/wakeups`. `layer` no longer provides `AlarmSlot`. The object can register its own callbacks with `Alchemy.makeCallback` beside it. The object's `alarm` handler runs the wakeup pass, as before. A slot left in `layer` is replaced by the callback slot, so remove it.

The name `streamsy/wakeups` is stored with each pending job. It is fixed from this release on. Do not register an app callback with that name.

To keep Streamsy as the only owner of the native alarm, pass `alarm: AlarmSlot.native(state.raw.storage)`. In that exclusive mode the host registers no callback, and the object must not call `Alchemy.makeCallback` or `scheduleEvent`. An object that moves from exclusive to shared mode keeps its pending wakeups: its next native alarm runs the pass, which books the callback job.

**Breaking change:** `objectHandlers` now also requires Alchemy's `RuntimeContext`. Call it in the object's per-instance Effect, which provides it.

Import `AlarmSlot` from `@streamsy/cloudflare/portable` in an Alchemy stack. See [Alchemy objects](https://streamsy.dev/docs/servers/cloudflare/alarms#alchemy-objects).

| Before                                                                                       | After                                                                                  |
| -------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `layer: Layer.mergeAll(storage, Host.alarmSlotLayer(state.raw.storage))` in `objectHandlers` | `layer: storage`. Shared mode, through the `streamsy/wakeups` callback                 |
| Streamsy as the only owner of the native alarm                                               | `layer: storage, alarm: AlarmSlot.native(state.raw.storage)`                           |
| `Alchemy.makeCallback` in a Streamsy object: not supported                                   | Supported in shared mode                                                               |
| `objectHandlers(...)`: `Effect<ObjectHandlers, never, Scope>`                                | `Effect<ObjectHandlers, never, Scope \| RuntimeContext>`, from the per-instance Effect |

### Projection transactions, renames and runners

#### Replace `commit:` with `transaction: true`

**Breaking change:** The `commit` field of the projection constructors and the `Commit` namespace are removed from `@streamsy/projection`, with no alias. A projection says `transaction: true` when its unit must land in the storage owner's transaction. Without it, the constructor decides how the unit lands:

| Constructor                         | Without `transaction`                                                                                                                      | With `transaction: true`                                                                     |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `fold`                              | State and offsets are saved in one compare-and-set                                                                                         | State and offsets are saved in the owner's transaction                                       |
| `emit`, `mapAccum`, `mapAccumBatch` | The input range and the output producer positions are pinned before the append. A retry appends no item twice                              | Output appends and the checkpoint commit together. Every output must be on the storage owner |
| `process`                           | At least once. The range is pinned, the handler runs, then the offsets are saved. A crash between the two repeats the handler on the range | Handler writes through the owner's client commit with the checkpoint                         |

A `fold` or `process` with a frontier stream (`frontier: Stream`) pins its producer positions on the default path, as the emit kinds do.

`transaction` accepts only `true`, so `false` and a computed boolean are type errors. A projection with `transaction: true` requires `StorageOwner`. One without it requires `CheckpointStore`. `cleanup`, `prepare` and the outputs of `process` require `transaction: true`. They are type errors without it, and `build` throws a `RangeError` for JavaScript callers. A definition that still has a `commit` property throws `RangeError("Projection <id>: commit was removed. Use transaction: true, or delete the field.")`.

`cleanup` runs in the owner's transaction on `Projection.forget` and `Projection.retire`, on every constructor with `transaction: true`. It replaces `Commit.transactionWithCleanup`.

`Commit.withCompensation` and `Commit.make` are removed with no replacement. For storage that Streamsy does not ship, build a `CheckpointStore` with `fromStore` from `@streamsy/projection/checkpoint`. The root exports `HandlerFailed`, `Folded`, `Emitted`, `Accumulated` and `OutputBatch` are removed. A bound projection has `writePath` in place of `commit`.

Stored records do not change. A 0.17 checkpoint, its pending unit and its producer positions load unchanged, and producer ids keep their `/v1` suffix. A record with a pending unit cannot be resumed by a declaration that does not pin, so let a binding finish its pending unit before you add `transaction: true` to it. Otherwise the next pass fails with `InvalidRecord` in phase `load`.

| Before                                                      | After                                               |
| ----------------------------------------------------------- | --------------------------------------------------- |
| `commit: Commit.transaction`                                | `transaction: true`                                 |
| `commit: Commit.checkpoint`, or no `commit` on `fold`       | Delete the line                                     |
| `commit: Commit.producer`                                   | Delete the line                                     |
| `commit: Commit.atLeastOnce`                                | Delete the line                                     |
| `commit: Commit.transactionWithCleanup(f)`                  | `transaction: true, cleanup: f`                     |
| `Commit.withCompensation(c, f)`                             | Removed                                             |
| `Commit.make({ ... })`                                      | A `CheckpointStore` from `fromStore`                |
| `import { Commit, Projection } from "@streamsy/projection"` | `import { Projection } from "@streamsy/projection"` |
| `binding.commit`                                            | `binding.writePath`                                 |

```ts
import { Projection } from "@streamsy/projection";

// Before
const tripled = Projection.emit({
  id: "tripled",
  inputs: { numbers: Numbers },
  outputs: { tripled: Tripled },
  commit: Commit.producer,
  emit: ({ item }) => ({ tripled: [item * 3] }),
});

const issueRows = Projection.process({
  id: "issue-rows",
  inputs: { events: Events },
  commit: Commit.transactionWithCleanup((key) => clearRows(key)),
  process: Projection.each((entry) => applyRow(entry)),
});

// After
const tripled = Projection.emit({
  id: "tripled",
  inputs: { numbers: Numbers },
  outputs: { tripled: Tripled },
  emit: ({ item }) => ({ tripled: [item * 3] }),
});

const issueRows = Projection.process({
  id: "issue-rows",
  inputs: { events: Events },
  transaction: true,
  cleanup: (key) => clearRows(key),
  process: Projection.each((entry) => applyRow(entry)),
});
```

A definition object built before the call widens `transaction: true` to `boolean`. Write `transaction: true as const` there, or pass the object literal to the constructor.

See [Guarantees and transactions](https://streamsy.dev/docs/projections/guarantees) and [Constructors](https://streamsy.dev/docs/reference/projection/constructors).

#### Rename `Projection.read` to `Projection.saved` and four colliding names

**Breaking change:** `Projection.read` is now `Projection.saved`, with no alias. Its span is `Projection.saved`. It still returns the `state` and `offsets` of the last saved checkpoint. Before the first run it returns the declared initial state and the start of each input. It does not move until a runner commits a unit. To fold the inputs' tail now, use `Projection.current`.

**Breaking change:** Four names in `@streamsy/projection` change, with no aliases.

- `unit.key` is now `unit.idempotencyKey`. It is the same value, stable across retries of one unit. The new name keeps it apart from `Projection.key(bound)`, which returns the projection's identity.
- The `PassResult` status `"progress"` is now `"committed"`. A pass returns it when it committed one unit. `"caught-up"` and `"source-closed"` do not change.
- The declaration field `retry` is now `bindingRetry`, on the five constructors, `View.circuit` and `View.circuitOutputs`. Its `schedule`, `maxAttempts` and `onExhausted` do not change. A declaration that still has a `retry` property throws `RangeError("Projection <id>: retry was renamed to bindingRetry.")`. The `retry` options of `Projection.follow`, `Projection.decide` and `View.live`, and the `ProjectionRetry` reference, keep their names.
- The `ProjectionFault` phase `"process"` is now `"handler"`. The other phases, `"load"`, `"read"`, `"pin"` and `"checkpoint"`, do not change. The `process` constructor, its `process` field and the `process` method of a bound projection keep their names.

Stored records do not change.

| Before                                                   | After                                                           |
| -------------------------------------------------------- | --------------------------------------------------------------- |
| `Projection.read(bound)`                                 | `Projection.saved(bound)`                                       |
| Span name `Projection.read`                              | Span name `Projection.saved`                                    |
| `unit.key`                                               | `unit.idempotencyKey`                                           |
| `result.status === "progress"`                           | `result.status === "committed"`                                 |
| `Projection.process({ ..., retry: { maxAttempts: 3 } })` | `Projection.process({ ..., bindingRetry: { maxAttempts: 3 } })` |
| `fault.phase === "process"`                              | `fault.phase === "handler"`                                     |
| `new ProjectionFault({ phase: "process", reason })`      | `new ProjectionFault({ phase: "handler", reason })`             |

```ts
// Before
const { state } = yield * Projection.read(total);
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  retry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.key)),
});

// After
const { state } = yield * Projection.saved(total);
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  bindingRetry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.idempotencyKey)),
});
```

#### Stop a binding on any failure whose `isRetryable` is `false`

**Breaking change:** An attached runner now stops a binding when its handler fails with any error whose `isRetryable` is the boolean `false`, as core's `isRetryableFault` reads it. Before, only a `ProjectionFault`, a `StorageFault` or an error that carried the `NonRetryable` marker stopped it. Any other error retried with backoff and no attempt limit.

A handler error that already has `isRetryable: false` therefore stops its binding on the first failure, where it retried in 0.17. To keep retrying it, remove the field or make it `true`. A stopped binding resumes after `registry.retry` or a restart, as before.

The `NonRetryable` marker stays exported and still stops a binding. A binding stopped by the marker or by a custom error's `isRetryable: false` flag stores the reason `NonRetryableHandler` and is not counted as exhausted, so `onExhausted` does not run. A non-retryable `ProjectionFault` keeps its own reason tag, and a non-retryable `StorageFault` stores `None` as its reason.

| Before                                                          | After                                                          |
| --------------------------------------------------------------- | -------------------------------------------------------------- |
| A handler error with `isRetryable: false` retries without limit | It stops the binding, with stored reason `NonRetryableHandler` |
| A handler error with `[NonRetryable]: true` stops the binding   | No change                                                      |

```ts
import { Schema } from "effect";

class Rejected extends Schema.TaggedError<Rejected>()("Rejected", {
  message: Schema.String,
}) {
  // Stops the binding under Projection.attach. No NonRetryable marker is needed.
  readonly isRetryable = false;
}
```

#### Runners are generic over the binding, and `Projection.Bound` is exported

**Breaking change:** `Projection.run`, `pass`, `follow`, `saved` and `current` now take the bound projection as one type parameter, `<B>(bound: B)`, and compute the state, offsets, error and services from `B`. `Projection.attach` and `ProjectionWakeup.attach` take the declaration the same way. Calls with a value infer the same types as before. Code that passed explicit type arguments to a runner, such as `Projection.run<I, E, R, Q, Result, S>(bound)`, must drop them or pass the binding's type instead.

The new `Projection.Bound` type accepts any bound projection: `declaration.singleton`, `declaration.at(params)` or a `View.circuit` binding. A declaration is not a `Bound`. Use it to write a helper that takes any bound projection. The helper keeps the binding's types, because the runner reads them from `B`. `Projection.current` takes only `fold` bindings, as before.

| Before                                                      | After                                                   |
| ----------------------------------------------------------- | ------------------------------------------------------- |
| No exported type for a bound projection                     | `Projection.Bound`                                      |
| `Projection.run<I, E, R, Q, Result, S, OR>(bound, options)` | `Projection.run(bound, options)` or `Projection.run<B>` |

```ts
const runLogged = <B extends Projection.Bound>(bound: B) =>
  Projection.run(bound).pipe(Effect.tap(Effect.log));

// state is number, and offsets has one key per input of `total`.
const { state, offsets } = yield * runLogged(total.singleton);
```

See [Runners](https://streamsy.dev/docs/reference/projection/runners) and [Faults](https://streamsy.dev/docs/reference/projection/faults).

### Typed offsets in projections, sync and live frames

#### Projection and `View.live` offsets carry the opaque `Offset` type

**Breaking change (types):** Projection positions are typed with core's opaque `Offset` instead of `string`. An input that a binding has not read yet is at `"-1"`, the protocol's read start, instead of the Streamsy zero offset. The new type `InputOffset` from `@streamsy/projection` is `Offset | "-1"`.

Projections now work against any Durable Streams server. They no longer check offsets against the Streamsy offset format, and they no longer start a read at the Streamsy zero offset.

| Before                                                                      | After                                                          |
| --------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `Offsets<Inputs>` (`Snapshot.offsets`, `Progress.offsets`) maps to `string` | Maps to `InputOffset`                                          |
| `Slice.from` and `Slice.nextOffset` are `string`                            | `InputOffset`                                                  |
| `Slice.offsets` and `Entry.offset` are `string`                             | `Offset`                                                       |
| `unit.ranges` `from` and `nextOffset` are `string`                          | `InputOffset`                                                  |
| `InputLag.committed` is `Offset`                                            | `InputOffset`                                                  |
| `registry.awaitOffset(binding, input, offset)` takes a `string`             | Takes an `InputOffset`. `"-1"` is reached at once              |
| StateTable `get`, `getMany`, `list` and `offset` return a `string` offset   | Return an `InputOffset`. A table with no rows yet is at `"-1"` |
| `View.live` snapshot `offsets` are `Offset`                                 | `InputOffset`. An input that no unit has read is at `"-1"`     |
| `Projection.saved` before the first unit gives the zero offset              | Gives `"-1"`                                                   |

```ts
// 0.17
Projection.decide(folderView.at({ folderId }), {
  input: "files",
  decide: ({ state, offsets }) =>
    Effect.succeed({
      value: state,
      items: DurableState.changes(Files, changes, { offset: Offset.make(offsets.files) }),
    }),
});

// 0.18
Projection.decide(folderView.at({ folderId }), {
  input: "files",
  decide: ({ state, offsets }) =>
    Effect.succeed({
      value: state,
      items: DurableState.changes(Files, changes, { offset: offsets.files }),
    }),
});
```

Drop `Offset.make` around projection offsets: they are typed already, and an option that takes a start offset accepts `"-1"` as well as an `Offset`. Code that compares a projection offset with `ZERO_OFFSET` to detect the start should compare with `"-1"`. Do not order `"-1"` against an offset with `compare`. A plain `string` no longer type-checks where a projection offset goes. Offsets are opaque, so compare them and do not parse them.

An empty input still makes an empty pass. It commits nothing, so the input stays at `"-1"` until a unit commits. That unit saves the input's real offset with the others, and it gives the input no range in `unit.ranges` and no frontier row. `Projection.lag` and `Projection.caughtUp` read an input at `"-1"` once from the start to tell whether it is empty.

Stored records do not change. Checkpoints, pinned units, producer positions and StateTable heads keep their offsets as strings and decode them at load. A 0.17 record that holds the zero offset loads and resumes from it. A record that 0.18 saves can hold `"-1"`, which 0.17 cannot load, so do not roll back once a binding has run on 0.18. See [Checkpoints and faults](https://streamsy.dev/docs/projections/checkpoints).

#### Sync positions carry `Sync.ReplicaOffset`, empty streams catch up on any server, and live frames type offsets

**Breaking change (types):** Sync replica positions are typed with core's opaque `Offset` instead of `string`. A replica that has not read its stream is at `"-1"`. The new type `Sync.ReplicaOffset` from `@streamsy/sync` is `Offset | "-1"`, the same union as projection's `InputOffset`.

| Before                                                      | After                         |
| ----------------------------------------------------------- | ----------------------------- |
| `Sync.StreamStatus.offset` (`engine.status`) is `string`    | `Sync.ReplicaOffset`          |
| `Sync.Commit.offsets` (`engine.commits`) maps to `string`   | Maps to `Sync.ReplicaOffset`  |
| The effect-ui `Status` query decodes `offset` as any string | Decodes `"-1"` or an `Offset` |

Code that reads these fields keeps working, because `Sync.ReplicaOffset` is a subtype of `string`. Code that builds a `Sync.StreamStatus` or a `Sync.Commit`, such as a test fake, needs `Offset.make(...)` or `"-1"`. Offsets are opaque, so compare them with `compare` and do not parse them. Do not order `"-1"` against an offset with `compare`.

**Behaviour change:** A replica of an empty stream now becomes caught up on any Durable Streams server. Sync used to mark an empty replica ready only when `head` returned the Streamsy zero offset, so against a server with another offset format the replica stayed `caughtUp: false`, and `settled` waited, until a message arrived. Sync now marks the replica caught up from its first catch-up read, when that read returns no messages and is up to date, at the read's `nextOffset`. It sends no extra request. Against a Streamsy server, an empty replica now becomes caught up after that read instead of after `head`.

The `@streamsy/http/adapter` live frame types carry offsets too: `openFrame` and `LiveOpenFrame.streamNextOffset` take an `Offset`, and `LiveBatch.nextOffset` and `LiveControlFrame.streamNextOffset` are a `StartOffset`. The Cloudflare live socket fails a catch-up read that has no `stream-next-offset` header instead of reading on at the empty offset. Its stored socket state does not change, so sockets that 0.17 accepted keep their position across a deploy.

See [Sync reference](https://streamsy.dev/docs/reference/sync) and [Protocol reference](https://streamsy.dev/docs/reference/http/protocol).

### Views errors and single-output View.circuit

#### Views errors say what happened and where

`PlanCheckFailed` now has a message, with one line for each issue: the circuit output and view, the operator, the path, the message and the code. Before, its message was empty.

**Breaking change:** Every declaration mistake now throws `PlanCheckFailed`, in place of `RangeError` or `ViewFault`. This covers `View.from`, `View.fn`, `View.circuit`, `View.circuitOutputs`, `View.live` and `View.local`. The new issue codes are `missing-parameter`, `unwrapped-output`, `duplicate-output-state`, `missing-output-view`, `unknown-output`, `unknown-output-collection`, `frontier-collection-target`, `no-output`, `routed-view-mismatch`, `invalid-option` and `unknown-collection` (plus `routed-output-read` for `View.saved`). `unsupported-sql-plan` splits into `non-equality-join` and `conflicting-source`. A `PlanIssue` is located as `ViewDataFault` locates a row: in place of `nodeId` it has `output` (the circuit output route, absent for live and local views), `view` (the view name, where it was the JSON plan name of a circuit view, such as `["output","top"]`) and `operator` (such as `top/0`, or `source`). `path` is the field within the operator, such as `orderBy`, in place of the plan index `nodes[1].orderBy`. `view` and `operator` are absent for an issue of the declaration as a whole. The `unstable-top-order` message says to end with `View.key.asc()`, and names the source key field when only `where` calls sit between the source and `top`. The `RangeError`s that `@streamsy/projection` throws for removed options (`version`, `commit`, `retry`) or a `frontier` mistake are unchanged.

**Breaking change:** `View.circuit` takes only `output` and has one signature, so the compiler reports a wrong view at its own field, for example `Property '"view row does not fit the output collection"' is missing`, in place of "No overload matches this call" at `output`. A circuit with several outputs uses `View.circuitOutputs`, with the same definition as before.

**Breaking change:** `PlanChanged` is renamed `ViewPlanChanged`, the name of its tag. In place of `namespace` it has the circuit `id`, the `generation` and the encoded `params`.

**Breaking change:** `ViewDataFault.reason` is a tagged error, one of `AbsentValue`, `TypeMismatch`, `NumericOverflow`, `KeyMismatch`, `InvalidKey`, `DuplicateOutputKey`, `AffectedKeysExceeded` (with `limit`), `UnroutableRow`, `FunctionFailed` (with `fn`, `version` and `cause`) and `AliasShadowsField` (with `alias`). Narrow it with `Effect.catchReason("ViewDataFault", tag, ...)`. In place of `node` the fault has `output` (the circuit output route, absent for live and local views), `view` and `operator`, such as `project/0` or `source`. A `View.fn` that throws now fails with `FunctionFailed`, which stops an attached binding; before, a throw other than `TypeError` was a retryable `ViewFault` with no location.

**Breaking change:** `ViewFault` is removed. A call on a closed local circuit or host fails with `ViewClosed { id }`. Params that do not re-encode, an operator store outside the owner transaction, an unsupported SQL dialect and any other engine error are defects, and a local call no longer turns a defect into a failure. `View.migrate` fails with `SqlError | StorageFault`: a stored layout newer than this release is a `StorageFault` that is not retryable, and a MySQL migration lock not acquired in 30 seconds is a retryable one. `CircuitError` is `ViewPlanChanged | ViewDataFault | ProjectionFault`. `View.live` readers fail with `LiveError`, `ViewDataFault | ProjectionFault`, and `View.local` calls with `LocalError`, `ViewDataFault | ViewClosed`.

**Breaking change:** `ViewPlanChanged`, `ViewDataFault`, `ViewClosed` and `PlanCheckFailed` have an `isRetryable` getter that returns `false`, so `isRetryableFault` reads them. The views errors no longer carry `[NonRetryable]: true`. An attached binding still stops on them without a retry, because projection now stops a binding on any failure whose `isRetryable` is `false`. Read `error.isRetryable` or `isRetryableFault(error)` in place of `error[NonRetryable]`.

`@streamsy/sync` catches `ViewClosed` and `ViewDataFault`, and also a defect, for each query: the query gets a `Sync.Failure` (tag `"SyncFailure"`) and the other queries keep running.

| Before                                                                  | After                                                                        |
| ----------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `instanceof PlanChanged`, `fault.namespace`                             | `instanceof ViewPlanChanged`, `fault.id`, `fault.generation`, `fault.params` |
| `Effect.catchTag("ViewPlanChanged", ...)`                               | Unchanged                                                                    |
| `fault.reason === "duplicate output key"`, `fault.reason.includes(...)` | `Effect.catchReason("ViewDataFault", "DuplicateOutputKey", ...)`             |
| `fault.node`, `fault.view === '["output","row"]'`                       | `fault.operator`, `fault.output === "output"`, `fault.view === "row"`        |
| `Effect.catchTag("ViewFault", ...)` on a local call                     | `Effect.catchTag("ViewClosed", ...)`                                         |
| `Effect.catchTag("ViewFault", ...)` on a circuit or `View.migrate`      | `ViewDataFault`, `StorageFault`, or a defect                                 |
| `expect(declare).toThrow(RangeError)`                                   | `expect(declare).toThrow(PlanCheckFailed)`                                   |
| `View.circuit({ outputs: { a, b }, views: { a: {...}, b: {...} } })`    | `View.circuitOutputs({ outputs: { a, b }, views: { a: {...}, b: {...} } })`  |
| `View.migrate`: `Effect<void, SqlError \| ViewFault, StorageOwner>`     | `Effect<void, SqlError \| StorageFault, StorageOwner>`                       |
| `View.live` reader error `CircuitError`                                 | `LiveError`                                                                  |
| `fault[NonRetryable] === true` on a views error                         | `fault.isRetryable === false`                                                |

```ts
import { Effect } from "effect";
import { View } from "@streamsy/views";

// Before
const circuit = View.circuit({ id: "shop", params, outputs: { summary, feed }, views });
const recovered = run.pipe(
  Effect.catchTag("ViewDataFault", (fault) =>
    fault.reason.startsWith("maxAffectedKeys") ? Effect.void : Effect.fail(fault),
  ),
);

// After
const circuit = View.circuitOutputs({ id: "shop", params, outputs: { summary, feed }, views });
const recovered = run.pipe(
  Effect.catchReason("ViewDataFault", "AffectedKeysExceeded", () => Effect.void),
);
```

See [Faults](https://streamsy.dev/docs/reference/views#faults) and [`View.circuit`](https://streamsy.dev/docs/reference/views#viewcircuit-and-viewcircuitoutputs).

### Local views changes and automatic transactions

#### Typed `View.local` changes and an automatic transaction

`View.upsert(state, collection, value)` and `View.remove(state, collection, key)` build the input changes of a local circuit. The compiler checks the collection name (and for `View.upsert`, the value) against the State class. `View.upsert` takes the collection schema's encoded row, does not encode or check it, and takes the key from the collection's key field, so it cannot fail. A seed can now mix rows of several State classes. `LocalSeedRow`, the upsert form of `LocalInputChange` that `open` takes in `seed`, is now exported. `LocalInputChange` keeps its shape.

**Breaking change:** `open`, `apply` and `close` of a local circuit now join the host transaction open on the calling fiber, or start one and commit it when none is open. A call outside `host.transaction` no longer fails with `ViewFault` ("Local Views require the active host transaction on this fiber"). Code that wraps each call in `host.transaction` keeps working, and one `host.transaction` around several calls still commits or rolls them back together. A local call from a fiber forked inside `host.transaction`, or inside the transaction of another host, is now a defect instead of a `ViewFault`.

`View.local` now takes `params` as any schema record (`LocalParams`), such as `Schema.Finite` or a `Schema.Struct`, not only string codecs. Views reads only each schema's `Type`, to type the parameter expressions and the values `open` takes. Nothing decodes or encodes the params. `LocalParamValues` and `LocalParameterExpressions` are exported for code that wraps `View.local`. `LocalDefinition` and `LocalOpenArgs` take a `LocalParams` record, which every `StreamRoute.ParamCodecs` record still satisfies.

`@streamsy/sync` passes `Sync.query` args to `View.local` as they are, and its `SeedRow` is `LocalSeedRow`.

| Before                                                                                                        | After                                                                |
| ------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `{ state: Orders.key, collection: "order", kind: "upsert", key: "o1", value } satisfies LocalInputChange`     | `View.upsert(Orders, "order", value)`                                |
| `{ state: Orders.key, collection: "order", kind: "delete", key: "o1" } satisfies LocalInputChange`            | `View.remove(Orders, "order", "o1")`                                 |
| `Extract<LocalInputChange, { readonly kind: "upsert" }>`                                                      | `LocalSeedRow`                                                       |
| `yield* host.transaction(circuit.apply(changes))`, and a bare `circuit.apply(changes)` fails with `ViewFault` | `yield* circuit.apply(changes)` commits on its own                   |
| A local call from a fiber forked inside a transaction or on another host fails with `ViewFault`               | It is a defect                                                       |
| `params` needs string codecs, such as `{ minimum: Schema.FiniteFromString }`                                  | `params: { minimum: Schema.Finite }`, or any schema with that `Type` |

```ts
import { View, type LocalInputChange } from "@streamsy/views";

// Before
const order = {
  state: Orders.key,
  collection: "order",
  kind: "upsert",
  key: "o1",
  value: { orderId: "o1", customerId: "c1", total: 12 },
} satisfies LocalInputChange;
const apply = host.transaction(circuit.apply([order]));

// After
const order = View.upsert(Orders, "order", { orderId: "o1", customerId: "c1", total: 12 });
const apply = circuit.apply([order]);
```

See [Maintain local views](https://streamsy.dev/docs/views/local) and [`View.local`](https://streamsy.dev/docs/reference/views#viewlocal).

## @streamsy/projection@0.17.0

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

## @streamsy/projection@0.16.0

### Run `StateTable` and `FoldByKey` on Postgres, MySQL, and in memory

`StateTable` and `FoldByKey` now run on Postgres, MySQL, and `MemoryStorage` hosts alongside SQLite and Cloudflare Durable Objects.

**Breaking change:** `StateTable` and `FoldByKey` now require `StateTableBackend` in place of `SqlClient.SqlClient`. Existing SQL hosts must provide `StateTableBackend.layerSql` alongside `Transaction.layer` over the storage owner's `SqlClient`.

```ts
import { Layer } from "effect";
import { CheckpointStore, StateTableBackend, Transaction } from "@streamsy/projection";
import { BunStorage } from "@streamsy/storage/bun";

const host = Layer.mergeAll(
  CheckpointStore.layer,
  Transaction.layer,
  StateTableBackend.layerSql,
).pipe(Layer.provideMerge(BunStorage.layer(group, { client })));
```

- **Postgres and MySQL:** `StateTable.migrate` now creates its tables on SQLite, Postgres, and MySQL (the SQLite DDL is unchanged). Key columns compare in byte order on every dialect so `list` pages match SQLite, and units lock the head row on Postgres and MySQL so concurrent syncs of one stream apply in turn. Postgres rejects NUL (`\u0000`) in collection names and keys; MySQL limits collection names to 64 code points and keys to 192 code points. Upserts past a dialect limit fail before writing with a non-retryable `ProjectionFault` (`invalid-record`), and `FoldByKey` checks rows before appending (`invalid-output`). See [Postgres](https://streamsy.dev/docs/storage/postgres#state-table-key-limits) and [MySQL](https://streamsy.dev/docs/storage/mysql#state-table-key-limits).
- **Memory hosts:** Provide `StateTableBackend.layerMemory` over `MemoryStorage` (requires `CommitBoundary`, no `migrate` needed). Writes stay private to the owner's transaction until commit, rollback drops them, and `list` matches SQLite byte order. Reads and writes inside a unit must run on the unit's fiber. See [Memory storage](https://streamsy.dev/docs/storage/memory#projections-state-tables-and-views).

See [`StateTableBackend`](https://streamsy.dev/docs/reference/projection/state-table#statetablebackend).

### Build frontier read models with `StateTable.unit`

Call `StateTable.unit(table)` inside a `Projection.mapAccumBatch` handler under `Commit.transaction` (with or without `frontier: true`). It creates a missing unwrapped output, syncs the table, and returns `UnitRows`: `load` and `get` read the unit's own writes before stored rows, `upsert` and `remove` record one change per call with headers while skipping unchanged rows, and returning `changes()` lets the kernel append them with frontier rows in one append. See [Publish frontier rows from a fold](https://streamsy.dev/docs/projections/fold-by-key#publish-frontier-rows-from-a-fold) and [`StateTable.unit`](https://streamsy.dev/docs/reference/projection/state-table#statetableunit).

### Unified `frontier` option and `Projection.frontier`

Projections now publish how far they have read each input through one unified `frontier` option, replacing `accepted` and renaming `Projection.wake`.

Each unit writes one `Streamsy.Frontier` row for every input it advanced (with `closed: true` when an input closes, even if its offset did not move; removed or expired inputs emit no row) and forwards frontier rows from any State input that declares a `Streamsy.frontier` collection (keeping the greatest offset per source). Both modes require `Commit.transaction` or `Commit.producer`:

- **`frontier: true`** on `Projection.emit`, `Projection.mapAccum`, `Projection.mapAccumBatch`, and `View.circuit` appends frontier rows to every fixed State output declaring a `Streamsy.frontier` collection (including units with no data rows). Passing `frontier: true` to `fold` or `process` is rejected at compile time and throws `RangeError` at runtime.
- **`frontier: FrontierStream`** on any projection kind and `StateTable.define` writes frontier rows to that frontier stream (or `Projection.perGeneration` of it) as part of the unit, ready to await with `Streamsy.awaitFrontier`. Emit kinds can also include a frontier stream in `outputs` under `frontier: true`.

### Breaking changes

1. **`accepted` removed:** Replace `accepted: X` with `frontier: X` on every projection declaration and `StateTable.define`. Passing `accepted` throws `RangeError`, and validation errors now say `frontier requires ...`. Frontier streams also now receive forwarded frontier rows from State inputs (previously `accepted` held only direct input offsets). The private output name remains `@streamsy/accepted` so in-flight producer retries stay idempotent across upgrades.

```ts
// Before
Projection.fold({ inputs, accepted: TotalsAccepted, commit: Commit.transaction, ... });
StateTable.define(Synced, { accepted: SyncedAccepted });

// After
Projection.fold({ inputs, frontier: TotalsFrontier, commit: Commit.transaction, ... });
StateTable.define(Synced, { frontier: SyncedFrontier });
```

2. **`Projection.wake` renamed to `Projection.frontier`:** `Projection.WakeOutput` is now `Projection.FrontierStream`, and `triggers` accepts `FrontierStream<{}>` classes. `Projection.frontier` keeps its existing checkpoints, producer positions, and stored rows, still deletes rows for removed/expired sources, does not forward State input frontiers, and no longer accepts an `accepted` option.

```ts
// Before
const filesWake = Projection.wake({ id: "files-wake", params, input: Files, output: UserWake });

// After
const filesFrontier = Projection.frontier({
  id: "files-wake",
  params,
  input: Files,
  output: UserFrontier,
});
```

See [Publish a frontier](https://streamsy.dev/docs/projections/frontier), [Frontier rows](https://streamsy.dev/docs/projections/outputs#frontier-rows), and [Write rows](https://streamsy.dev/docs/streams/frontier#write-rows). `/docs/projections/accepted` redirects to `/docs/projections/frontier`.

## @streamsy/projection@0.15.0

### Require Effect 4.1.5 and Alchemy beta.87

**Breaking change:** Streamsy now requires `effect` and any `@effect/*` peers at `^4.1.5`. Upgrade the Effect family together.

The optional Alchemy integration requires exactly `alchemy@2.0.0-beta.87` and `@alchemy.run/cloudflare@2.0.0-beta.87`. Install both when using `@streamsy/serve/alchemy`.

On Node, `Node.listener` leaves the answer before the routes serve and after they stop to Effect's `NodeHttpServer`. It stays 503 with the body `service unavailable` and `Retry-After: 1`. It now has `Cache-Control: no-store` and keeps the connection open. With Effect 4.1.5 and Streamsy 0.14.0, such a request got no answer. Bun and Deno answer 503 instead of 404 in the same gap. See [the Node listener](https://streamsy.dev/docs/reference/serve/node).

`expiresAt` and `Stream-Expires-At` follow Effect 4.1.5 `DateTime.make`, which also accepts the zone names `UTC`, `UT`, `EST`, `EDT`, `CST`, `CDT`, `MST`, `MDT`, `PST` and `PDT`, such as `Sat, 01 Jan 2028 00:00:00 UTC`.

## @streamsy/projection@0.14.0

### Give nested SQL clients their own transactions

In 0.13.0, nesting `CommitBoundary.withTransaction` on a second SQL client ran the inner body without a transaction, so a failure could leave partial writes behind.

- **Independent inner transactions:** A nested `CommitBoundary.withTransaction` on a second SQL client now opens its own transaction, which commits first and survives an outer rollback. Non-transactional projections running on the second client now save their checkpoints inside a transaction. Durable Object clients still share the driver's transaction.
- **Stricter boundary and lifetime checks:** Open `CommitBoundary.withTransaction` before nesting raw `sql.withTransaction` on that client. Mutating a second client inside its raw `sql.withTransaction` while only the first client's boundary is open now dies instead of running. Fibers or finalizers that outlive a transaction body and reuse its old context now die if they attempt to enter the boundary or mutate storage.

See [Commit with your own tables](https://streamsy.dev/docs/storage/sqlite#commit-with-your-own-tables).

### List projection bindings and routed outputs on MySQL (schema v4)

`Projection.bindings`, startup binding discovery for attached projections, and `Projection.retire` / `Projection.forget` for bindings with routed outputs now work on MySQL. Durable pending marks on MySQL also now support encoded params longer than 512 code points, and both attach hosts reject MySQL projection IDs longer than 255 code points when durability is enabled.

**Breaking change (MySQL schema v4):** Opening a MySQL database adds `full_key` to `streamsy_owner_records` and `full_params` to `streamsy_projection_pending`, upgrading MySQL storage to schema version 4. Streamsy 0.13.0 cannot open a MySQL database at version 4. SQLite and Postgres remain at schema version 3.

**Upgrade steps for MySQL:**

- Stop every 0.13.0 process before opening the database with this release. A running 0.13.0 process can read the fitted form of a long pending mark, fail to decode it, and delete the mark without running the binding (leaving it idle until its next commit).
- Any MySQL owner key longer than 512 code points written by 0.13.0 becomes listable again after its next write; until then, listing a range containing that key fails.

See [MySQL owner record listing](https://streamsy.dev/docs/reference/storage/sql-storage#mysql-owner-record-listing).

### MySQL storage transactions default to `READ COMMITTED`

**Breaking change:** On MySQL, `CommitBoundary.withTransaction` now sets `READ COMMITTED` for each transaction regardless of the session, pool, or global default (including `SERIALIZABLE`), so every plain read takes a fresh snapshot. At this isolation level, locking reads cannot lock absent rows or guard ranges against inserts—use a unique key or lock an existing parent row instead.

This isolation level ensures consistent reads across concurrent hosts:

- Views circuits in a host transaction read operator state consistent with checkpoints when another host advances the binding (with or without earlier application reads, and when running two circuits in one transaction).
- `Projection.forget` sees a routed binding's first checkpoint committed concurrently by another host.
- `Projection.bindings` sees newly committed bindings from other hosts during the same transaction.

**Configuration and requirements:**

- **Opting out:** Set Effect's `SqlClient.BeginTransaction` to `"START TRANSACTION"` to use the session default. Running under `REPEATABLE READ` reintroduces stale Views results in the sequences above and causes `Projection.forget` to fail with a retryable `token-conflict` if its snapshot predates a new checkpoint.
- **Multi-statement requests:** Storage sends `SET TRANSACTION` and `START TRANSACTION` in one request (per-transaction only; keep the session in autocommit). Effect's `mysql2` client enables multi-statement support by default, whereas passing `-MULTI_STATEMENTS` or using a custom client without it fails at the first transaction.
- **Binary logging:** With binary logging enabled, InnoDB writes in `READ COMMITTED` transactions require `binlog_format=ROW` or `MIXED` (logged by row in mixed mode).

See the [MySQL isolation-level reference](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) and [MySQL transactions](https://streamsy.dev/docs/reference/storage/sql-storage#mysql-transactions).

### Use `generation` instead of `version` on projections and Views circuits

**Breaking change:** Projection and Views circuit declarations now use `generation` alone to version stored state and rebuilds, and reject any defined `version` with `RangeError`.

- **Declarations:** Remove `version: 1` to keep the existing generation. For any other version, remove `version` and raise `generation` above every generation the `id` has previously used.
- **Types and custom stores:** `ProjectionKey`, `Unit`, and the derived declaration and binding types no longer have a `version` field. If custom stores or handlers included `key.version` or `unit.version` in storage keys, substitute the literal `1` to preserve keys for the former default version. Passing a key object with a defined `version` other than `1` to `recordKey`, `Projection.forget`, or a `fromStore` checkpoint store throws `RangeError`.
- **Unchanged:** `View.fn(name, version, implementation)` keeps its function version argument.

When upgrading a declaration that used a `version` other than `1`, stop the old runners, retain full input history, and prepare output addresses before starting the upgraded process. Let the new generation catch up and move readers before retiring the old binding with a one-off 0.13.0 script that only calls `retire`. See [Migrate a declaration that set `version`](https://streamsy.dev/docs/projections/checkpoints#migrate-a-declaration-that-set-version).

### Unified transaction commits on SQL and memory hosts

`Commit.transaction` and `Commit.transactionWithCleanup` now use one unified transaction model across SQL and `MemoryStorage` hosts: compose `Transaction.layer` and `CheckpointStore.layer` over the same storage owner so each unit, its outputs, and its checkpoint (or lifecycle cleanup on `forget`/`retire`) commit together.

**Breaking change:**

- `Transaction` no longer exposes a `sql` field. Read `SqlClient` from Effect context where SQL is needed, and use `Layer.provideMerge` when composing the host so the storage owner's `SqlClient` remains in the runner's context (including for `StateTable` and `FoldByKey` runners).
- The `Commit.transactionWithCleanup` callback now takes only the checkpoint key.
- `StateTable` and `FoldByKey` fail with `unsupported-composition` if `SqlClient` has no open transaction. Wrap direct `table.sync()` calls in `Transaction.withTransaction`.
- The transaction now verifies checkpoint ownership on every unit, including units without routed outputs. Use the `load` function provided by `CheckpointStore.layer` directly—wrapping `load` drops owner metadata and fails with `unsupported-composition`.

See [`Commit.transaction`](https://streamsy.dev/docs/reference/projection/commit#committransaction).

### Retire forgotten routed streams and undecodable checkpoints

- `Projection.forget(bound)` now marks routed output records as forgotten rather than deleting them, so `Projection.retire` can still locate and clean up those streams. Pass the binding from `declaration.at(params)` with its routed outputs. Replay checks that each forgotten stream starts empty and open.
- `Projection.retire` can now write a tombstone over an undecodable checkpoint and close or remove its streams in the same call.
- **Breaking change:** `Retired.streams` replaces `Retired.outputs` and `Retired.routed`, and `Projection.RetiredOutput` is renamed to `Projection.RetiredStream` with an `output` field. The array is sorted by output name and stream id, and includes shared wrapped outputs as well as the wrapped accepted stream under `"@streamsy/accepted"`.
- **Custom stores:** Custom `RouteRecords` implementations must now provide `state` and `forget` (`fromStore` from `@streamsy/projection/checkpoint` supplies both). See [`RouteRecords`](https://streamsy.dev/docs/reference/projection/checkpoint-store#routerecords).

**Upgrade notes:**

- Bindings forgotten under 0.13.0 have no route records left, so `retire` cannot discover their routed streams.
- Keep 0.13.0 runners stopped after upgrading: a 0.13.0 runner trusts forgotten route records and can append replayed data into old streams.
- Routed `forget` (for an existing checkpoint) and routed `retire` fail with `unsupported-composition` when the owner store cannot list the binding's records (such as a MySQL range containing a legacy hashed key).

See [Forget](https://streamsy.dev/docs/projections/checkpoints#forget) and [Retire a generation](https://streamsy.dev/docs/projections/checkpoints#retire-a-generation).

### Prevent `Projection.forget` cleanup from overlapping another host's first unit

In 0.13.0 on Postgres, a `Projection.forget` under `Commit.transactionWithCleanup` that saw no checkpoint could run its cleanup after another host committed the binding's first unit, leaving the checkpoint behind without its cleaned-up rows while reporting success.

- `Commit.transaction` and `Commit.transactionWithCleanup` now re-check the checkpoint after running cleanup. If a checkpoint exists, the forget rolls back and fails with a retryable `token-conflict`. This covers routed and unrouted bindings, including MySQL at `REPEATABLE READ` (requires `@streamsy/storage` at the same version).
- A cleanup callback that catches a SQL error now fails `forget` instead of reporting success on a rolled-back MySQL transaction.

Always stop and drain a binding's runners before calling `forget`. To clean up a binding left with a checkpoint and missing rows by an earlier release, stop its runners and forget it again, or raise `generation`. One limit remains: if two hosts race to commit a binding's first unit on Postgres or MySQL, one wins while the slower host can hit a non-retryable `invalid-output` (or `ViewDataFault` on a routed Views circuit), stopping the binding until `Registry.retry` or restart—run one host per binding. See [One writer](https://streamsy.dev/docs/projections/checkpoints#one-writer).

## @streamsy/projection@0.13.0

### Stop a binding on a permanent handler error

Mark a typed handler error as permanent with `readonly [NonRetryable] = true`, using `NonRetryable` from `@streamsy/projection`. When an attached binding fails with that error, the runner stops the binding at once. It does not step the retry schedule or call `onExhausted`. `registry.failed` reports the binding as stopped with `exhausted: false` and failure reason `non-retryable-handler`. Other handler errors and defects still retry under the declaration's `retry` policy. [Binding retry](https://streamsy.dev/docs/reference/projection/runners#binding-retry)

```ts
import { Schema } from "effect";
import { NonRetryable } from "@streamsy/projection";

class UnknownAccount extends Schema.TaggedError<UnknownAccount>()("UnknownAccount", {
  account: Schema.String,
}) {
  readonly [NonRetryable] = true;
}
```

### Rebuild a projection into a new generation

You can now change a projection's handler and replay its inputs into fresh output streams, while readers stay on the old streams until you move them. The steps are:

1. Wrap the projection's outputs with `Projection.perGeneration`, so each generation writes to its own streams.
2. Raise `generation` and attach. The runner replays the existing bindings in the background.
3. Wait with `Projection.caughtUp`, then move readers to the new streams.
4. Call `Projection.retire` to close or remove the old generation.

The next four sections describe each step. [Rebuild a projection](https://streamsy.dev/docs/projections/rebuild) is the full guide, with an in-place procedure and a side-by-side procedure.

### Put the generation in an output's address

Wrap a projection output, or the wake class in `accepted`, with `Projection.perGeneration(route, param)`. The named route parameter takes the declaration's `generation`. The binding's params fill the other parameters.

```ts
class Doubled extends Streamsy.json<Doubled>()("Derived/Doubled", "doubled/:user/g/:rev", {
  params: { user: Schema.String, rev: Schema.FiniteFromString },
  schema: Schema.Finite,
}) {}

const doubled = Projection.emit({
  id: "doubled",
  generation: 2,
  params: { user: Schema.String },
  inputs: { input: Input },
  outputs: { doubled: Projection.perGeneration(Doubled, "rev") },
  commit: Commit.transaction,
  emit: ({ item }) => ({ doubled: [item * 2] }),
});

// The projection writes to doubled/u1/g/2. A reader pins an address the same way.
const pinned = Doubled.at({ user: "u1", rev: 2 });
```

`Commit.transaction` and `Commit.producer` create a wrapped stream on its first write and check that it starts empty. A failed check fails the unit with the non-retryable reason `invalid-output`. Pass `{ shared: true }` as the third argument to skip the check for a stream that several writers share. Call `Projection.createOutputs(bound)` when readers need the streams before the first unit commits.

`Projection.isPerGeneration` recognizes a wrapped output, and `Projection.generationBinding` reads its route, generation parameter, `shared` flag and `routeBy` names. [Generation-addressed outputs](https://streamsy.dev/docs/projections/outputs#generation-addressed-outputs)

### Replay existing bindings when you attach a new generation

When you raise `generation` and attach the declaration, `Projection.attach` and `ProjectionWakeup.attach` list the live checkpoints for the projection id. Each binding with no checkpoint at the declared generation gets its generation-addressed outputs created and is queued for replay. A projection with no params queues its `{}` binding.

Pass `bindings` to either attach form to choose the replayed bindings yourself. It is an Effect that returns decoded params. Use it when you run a new projection id beside the old one, on MySQL, or when bindings that never committed a unit must replay.

```ts
Projection.attach(totalsV2, { durable: true, bindings: Projection.bindings(totalsV1) });
```

`Projection.bindings(declaration, { generation })` lists the decoded params of the bindings with live checkpoints for a projection id. Without `generation` it lists every generation. It fails with `InvalidBinding` when stored params no longer decode, and with `unsupported-composition` on MySQL and on checkpoint stores that cannot list.

When startup cannot list bindings, or the `bindings` Effect fails, attach logs the cause and skips startup replay. Live commits and triggers still run. [Choose the binding inventory](https://streamsy.dev/docs/projections/rebuild#choose-the-binding-inventory)

### Check replay progress

Capture `Projection.tails(binding)` once, then wait with `Projection.caughtUp(binding, tails)` until the binding's checkpoint reaches those input offsets and closes. Producers can keep writing while you wait. `caughtUp` has no timeout, so add your own.

`Projection.lag(binding, tails)` returns the committed and target offset of each input and a `caughtUp` flag. `Tails` is a Schema, so you can store the captured value and check it later. [Check replay progress](https://streamsy.dev/docs/projections/rebuild#check-replay-progress)

### Retire the old generation

Call `Projection.retire(declaration, params, { generation })` to fence the generation's checkpoint and remove its exclusively owned generation-addressed outputs. Pass `streams: "close"` to keep their data and let readers reach the end. The returned `Retired` value reports a `RetiredOutput` for each output. A later run of the retired generation fails with the non-retryable reason `retired-generation`. [Retire a generation](https://streamsy.dev/docs/projections/checkpoints#retire-a-generation)

Two more calls remove what a retired binding leaves in SQL:

- `Commit.transactionWithCleanup(cleanup)` runs your cleanup in the same transaction as `Projection.forget` or `Projection.retire`. Run the cleanup SQL with the supplied client, so a failure rolls back the lifecycle call and the cleanup together. [Commit reference](https://streamsy.dev/docs/reference/projection/commit#committransactionwithcleanup)
- `StateTable.clear(table)` deletes a retired stream's cached rows and applied offset. [Clear a retired stream's rows](https://streamsy.dev/docs/projections/state-table-operations#clear-a-retired-streams-rows)

### Route one binding's output to many streams

Pass `routeBy` to `Projection.perGeneration(route, generationParam, { routeBy: ["workspace", "date"] })` when one binding writes to several stream addresses. Each name in `routeBy` must be a distinct route parameter. The handler supplies those values, the generation fills the generation parameter, and the binding's params fill the rest. A routed output cannot be `shared`. [`Projection.perGeneration`](https://streamsy.dev/docs/reference/projection/constructors#projectionpergeneration)

Declare routed outputs in `Projection.process` with `Commit.transaction` or `Commit.transactionWithCleanup`. In `process`, `outputs[name]` is a `RoutedHandle`. Its `open(routeParams)` returns the stream address and creates the stream on first use, which must find the stream empty and open. The stream creation, the appends and the checkpoint commit in one transaction.

`Projection.retire` closes or removes the streams that a routed output opened and reports them in `Retired.routed`, an array of `RetiredOutput` for each output name. `Projection.forget` clears the binding's record of those streams. On MySQL, which cannot list owner records, routed retirement fails with `unsupported-composition`.

### Check these changes when you upgrade

- **Triggers rescan once.** Trigger cursors are now kept for each generation, so a new generation reads its trigger streams from the start. The stored cursors have no generation, so the first pass of each attached projection with `triggers` after the upgrade also reads them from the start. Expect that pass to schedule every member named in the retained trigger history once.
- **New fault reason.** `ProjectionFault.reason` gains `retired-generation`. Add it to exhaustive switches over `reason`.
- **Custom checkpoint stores.** `CheckpointStoreApi` gains two optional members, `list` and `routes`. `CheckpointStore.layer` and `CheckpointStore.layerMemory` implement both. A custom store without them keeps working, but attach skips startup replay, `Projection.bindings` fails, and opening a routed output fails with `unsupported-composition`. For a store built with `CheckpointStore.fromStore`, implement `EncodedStore.list(prefix)` to get both. [`CheckpointStoreApi`](https://streamsy.dev/docs/reference/projection/checkpoint-store#checkpointstoreapi)

## @streamsy/projection@0.12.0

### Set a retry policy for each projection declaration

All five projection constructors accept `retry` with a timing `schedule`, a failed-run
budget `maxAttempts`, and an `onExhausted(unit, failure)` hook. Both attach hosts stop
exhausted bindings and list them in `registry.failed` with `exhausted: true`.
`registry.retry` permits another run. New input during backoff preserves the budget
and stored deadline; success clears the failure count. The default remains unlimited
retry with delays doubling from 1 s to 1 hour. Use schedules based on step count;
schedules depending on input or elapsed time are unsupported.

Hooks run at least once before stopping; use `unit.key` to dedupe. When the exhausting
failure occurs before a unit forms, the hook is skipped and logged. Hook failures are
logged and the binding stops anyway. Non-retryable faults stop without the hook.
`ProcessContext.attempt` starts at 1 for each binding and increases after failures;
direct `Projection.run` and `Projection.follow` always supply 1.

**Breaking change:** `AttachOptions.retry` is now `passRetry`. Rename the option on
`Projection.attach` and `ProjectionWakeup.attach`. Its meaning is unchanged: it paces a
failed drain pass. `retry` now names the binding retry policy on a declaration, and an
attach call that still passes `retry` fails with a `RangeError`.

See [binding retry](https://streamsy.dev/docs/reference/projection/runners#binding-retry).

### Run projection bindings in parallel

Pass `concurrency` to `Projection.attach` or `ProjectionWakeup.attach` to run several
bindings at once. The default is `1`; each binding still runs its units in order,
and a failed binding backs off alone. The option must be a positive safe integer.

SQLite serializes `Commit.transaction` handlers; Postgres and MySQL run them up to
the pool size. `Commit.atLeastOnce` handlers run in parallel on every host. Keep
concurrency below the pool size, use the provided `SqlClient` in the handler's fiber,
and append to shared outputs last. See [binding concurrency](https://streamsy.dev/docs/reference/projection/runners#binding-concurrency).

### Read the offset of each local projection entry

`Slice.offsets` now gives the storage offset of every item on local inputs, and
`Entry.offset` gives the corresponding offset in entry handlers. Reading from
`entry.offset` resumes after that entry. Pinned retries retain the same offsets.
Non-empty HTTP inputs have `offsets` undefined and entries omit `offset`, because
the protocol supplies page boundaries only. Every empty slice has `offsets: []`,
including skipped inputs and timer-only units.
See [slices and entries](https://streamsy.dev/docs/reference/projection/units#slice).

### Schedule a projection family and rescan its trigger history

`registry.schedule` now accepts an array of bindings of one projection, validates
them all before writing marks, coalesces duplicates and wakes the runner once.
Empty arrays do nothing; mixed projection ids fail with `RangeError`. A storage
failure in a later chunk can leave earlier marks written; repeating the request is safe.

After a fold fix, call `registry.rescan(projectionOrId, WakeClassOrStreamId)` to reset
one trigger cursor to the start, clear its stop and wake the runner. The reset is
stored in both durability modes. A first attach already reads from the start, so a
new family needs no rescan. Both requests work on the process and alarm hosts.
See [runner requests](https://streamsy.dev/docs/projections/run#observe-attached-runners).

### Follow wake streams on another owner

`Projection.attach` can now use a wake stream on another owner in `triggers`.
Provide its stream class through the remote or other owner's protocol layer.
A scoped live-read follower wakes the runner on new rows. Each remote page's
cursor commits locally with its durable pending marks, so restart resumes from
that page boundary.

Remote read failures use `passRetry` after local bindings run; local commits
during pass backoff wait until it ends (up to 30 seconds by default). Invalid
trigger data stops only that stream. `ProjectionWakeup.attach` rejects remote
triggers with a `RangeError` naming the stream; it accepts only triggers on its
own storage owner. See [Trigger streams](https://streamsy.dev/docs/projections/run#trigger-streams).

### Observe, retry and trigger attached projections

`Projection.Registry` is a new in-process view of the runners that `Projection.attach` and `ProjectionWakeup.attach` start. Use it to check runner health, inspect failed bindings, request runs and wait until a projection has read your write. Trigger streams request projection runs from a wake stream; accepted streams publish how far a projection has read each input.

Provide `Projection.Registry.layer` below your attach layers so every attachment sees the same registry. On a Durable Object, put it in the object's `layer` next to `CheckpointStore.layer`. Each runner registers under its projection id and unregisters when its attach scope closes. Two attachments with the same id in one registry fail the layer build. See [Observe attached runners](https://streamsy.dev/docs/projections/run#observe-attached-runners).

The registry has these members:

- `status` reports each runner's `state`, consecutive pass `failures`, `retryAt`, `active`, `queued` and `lastPassAt`. Both modes include a `marks` summary with disjoint `fresh`, `sleeping`, `retryDue`, `backingOff` and `stopped` counts, plus `nextDueAt`. The runner's `failure`, `stopped` count and `triggers` expose pass, binding and trigger-stream stops. `status` fails with `StorageFault` if it cannot read the mark counts.
- `changes` emits the status list on subscription and after runner changes. A slow subscriber keeps at most one pending notification. The stream logs and skips failed snapshots and stays open.
- `schedule(binding)` makes that binding due for the next pass, overriding its backoff or stop. It returns before processing finishes and fails with `InvalidBinding` when encoded params do not round-trip through the attached declaration.
- `retry(target)` makes failed and stopped bindings due now and returns the number of changed marks. A repeat before execution returns zero. Pass an id or declaration to select its failed bindings and resume stopped trigger streams, or a binding to select one mark. Resuming a trigger stream or failed pass adds nothing to the count.
- `failed(target, { limit })` lists failed bindings, stopped first, then by deadline. Entries include encoded `params`, `attempts`, `dueAt` (`None` while stopped), `stopped` and the stored failure's time, optional reason and message. The limit defaults to 100 and accepts integers from 1 to 1,000. Durable failures remain readable after eviction.
- `events` emits future binding observations. `Ran` carries status, unit count and input offsets. `Failed` carries attempts, failure, stopped state and a retry deadline in either mode (`None` for a stop). `Dropped` reports a source removed before the binding's first run. Events have no replay and buffer without a limit, so close subscriptions when finished.
- `awaitOffset(binding, input, offset)` subscribes before reading the checkpoint, then waits for the requested input offset. A matching failed run prompts a checkpoint reread for units already committed. A different attached version or generation fails with `ProjectionFault` reason `identity-mismatch`. Add `Effect.timeout` to bound the wait.

Requests resolve by projection id and fail with `NotAttached` when it is missing. `schedule` and `retry` end the runner's current wait and permit one pass, including after a finite pass policy is exhausted. They preserve that policy: another failed pass after exhaustion returns straight to `failed`, with no automatic delay. On an object, both methods reconcile the host alarm before returning. `Projection.Registry.isFor(binding)` matches events by id and encoded params; `RunnerEvent` exports constructors, `$is` and `$match`.

Pass `triggers: [FolderWake]` to request source bindings from a fixed-address wake stream; the process host also supports remote triggers, while the alarm host accepts only its own storage owner's triggers. See [Trigger streams](https://streamsy.dev/docs/projections/run#trigger-streams) for ownership, cursor recovery and validation rules.

Set `accepted` to a wake class on a declaration to publish the offset of each input that moved in a unit. State tables use `StateTable.define(State, { accepted: TotalsAccepted })`. Accepted offsets require `Commit.transaction` or `Commit.producer`, including on folds. Transactional rows commit with the checkpoint; producer rows can be visible before checkpoint settlement and deduplicate on retry. `Streamsy.awaitWake(Wake, params, { stream, offset })` waits over local or remote storage. It reads from the start unless a fourth argument supplies `{ from: savedWakeCursor }`; only rows after that cursor can satisfy the wait. See [Accepted stream](https://streamsy.dev/docs/projections/accepted).

In `@streamsy/serve`, `Wakeup.bind(host)` receives `reconcile`, `retry` and retry `state` effects that work outside requests. An optional `retryable(cause)` returning `false` stops automatic run retries without stepping the schedule. A non-retryable `StorageFault` from `next` does the same. `changed` runs after a run or failed deadline read updates retry state. `ProjectionWakeup` supplies these hooks for the registry. A cold start makes stopped durable bindings due once; a still-broken binding stops again. Stopped marks alone arm no alarm. See [Projections on alarms](https://streamsy.dev/docs/servers/cloudflare/alarms#projections).

### Changed behaviour

**Breaking change:** Attached runners call the `passRetry` schedule for timing only, once per retryable failed pass with no failure input. A source write or trigger row records work without shortening backoff or ending a stop. In both durability modes, a retryable failed binding waits alone, by default from 1 s doubling to 1 hour; a finite pass schedule no longer bounds non-durable binding retries. See [binding retry](https://streamsy.dev/docs/reference/projection/runners#binding-retry) for the declaration's policy. The runner stops the binding, trigger stream or pass that hits a known non-retryable fault and reports the cause. `registry.retry` or the next runner start resumes it; `registry.schedule` also resumes a selected binding. Handler errors and defects retry on attached runners. `Projection.follow` now retries `token-conflict` and `output-busy` on its schedule, while other handler errors and defects still fail its stream. Structurally typed wake outputs must supply `paramCodecs`, as `Streamsy.wake` classes already do; structural `Attachable` values must include `version` and `generation`.

**Breaking change:** Opening SQL storage upgrades the schema to version 3, including each existing Durable Object on its next acquisition. Projection marks gain `stopped`, `failed_at`, `failure_reason`, `failure_message` and nullable `wake_at`; existing sequence numbers, attempts and due times remain intact. There is no downgrade from schema version 3: a release that supports only version 2 refuses the database, so returning to it requires restoring a pre-upgrade backup. Custom durable-mark adapters must implement the updated internal `ProjectionMarksApi`: `summary`, stopped-aware reads and `retry`, `fail` in place of `defer`, plus `resume`, bounded `failed` and `sleep`; the marks-level `deferred` method is removed. `clear` resets failure state when a newer sequence keeps the mark. The storage contract checks these rules. See the [marks contract](https://streamsy.dev/docs/reference/core/memory-storage#types-with-no-exported-name) and [SQL migration rules](https://streamsy.dev/docs/reference/storage/sql-storage#sqlstoragelayer).

### Request a process wake with its checkpoint

Return `Projection.wakeAt(time)` from a `Projection.process` handler to record its
next wake, using epoch milliseconds or an Effect `DateTime`. Returning nothing
clears it. Use `Commit.atLeastOnce` or `Commit.transaction`, including compensation
wrappers, so the request commits with the checkpoint.

A due unit carries the recorded time as `unit.due`, and its key includes that time
for idempotent retries. Without new input it has empty slices and ranges.
`Progress.wakeAt` reports the next recorded deadline. `run`, `pass` and `follow`
handle due timers when they run; each cycle makes at most one due unit without
input. Attached process and Durable Object hosts wake at the deadline. A process
wait rechecks wall time every 30 seconds while a deadline exists, including after
host suspend. Backoff delays a wake; stops keep it until retry or restart. With
`durable: false`, restart or eviction loses the wake until the next input. Return
a time after `unit.due` to avoid repeatedly running an immediately due timer.

`RunnerStatus.marks.sleeping` counts sleeping bindings separately from pending and
failed work. `RunnerEvent.Ran.wakeAt` reports the next recorded wake. Schema
version 3 adds nullable `wake_at` to projection marks on every SQL host.

See [process timers](https://streamsy.dev/docs/projections/process#timers).

## @streamsy/projection@0.10.0

### State tables and keyed folds

`StateTable` keeps the rows of a Durable State stream in SQL tables on the stream's storage. `StateTable.define(State)` returns an ordinary projection declaration, so `Projection.attach`, `ProjectionWakeup.attach`, `follow` and `run` keep the table current. Attach it with `durable: true`. The table stores the canonical JSON of each change's value and never decodes it with the collection schema, so `StateTable.rebuild` makes the same rows from the stream alone. A bound table reads rows with `get`, `getMany` and `list`, each with the offset that the rows reflect. `sync` applies the stream up to its tail in the caller's transaction, and fails only with a `ProjectionFault`. The declaration and the bound table have the types `StateTable.Declaration` and `StateTable.Bound`.

Run `StateTable.migrate(sql)` once at host start. It creates `streamsy_state_heads` and `streamsy_state_rows` outside the storage migrations, so the storage version does not change. The tables support the SQLite family only.

`FoldByKey.process(table, spec)` builds a `Projection.process` handler that folds input records into one collection of a State stream. Each unit calls `sync`, loads the previous rows of its keys, and appends one change for each changed key. The handler has the type `FoldByKey.Handler`. A row whose key field differs from its key fails the unit with a typed `FoldByKeyError`. A wire, SQL or schema failure fails it with a `ProjectionFault`. A callback that throws is a defect, as in every other handler kind. Attach folds with `durable: true`.

`Projection.attach` now logs and retries a pass that fails with a defect. Before, a handler that threw under memory-mode `attach` ended the runner of that projection with no log.

In `@streamsy/core`, a `Streamsy.state` class and a `StreamRoute.state` route keep their `params` codec record as `paramCodecs`. `StateTable.define` reads it.

**Breaking change:** a `Projection.process` handler takes a context object as its third argument, in place of `prepared`. Write `process: (batch, unit, { prepared }) => ...` where you wrote `process: (batch, unit, prepared) => ...`. A handler that takes only `(batch, unit)` is unchanged, and so is `prepare`. The context types are `ProcessContext` and `OutputsContext`.

`Projection.process` takes an optional `outputs` map under `Commit.transaction`. The Commit checks each output before the handler runs, and `prepare` and `process` get the bound output addresses as `context.outputs`.

A fold's `id`, `version` and `generation` are its identity. A renamed fold folds its sources again over the old rows and doubles counters with no error, so treat a rename as a fold fix. See [Operate State tables](https://streamsy.dev/docs/projections/state-table-operations).

## @streamsy/projection@0.9.0

### Require Effect 4.1.2 and Alchemy beta.85

**Breaking change:** Streamsy now requires `effect` and any `@effect/*` peers at `^4.1.2`. Upgrade the Effect family together. Effect 4.0.x is no longer supported.

The optional Alchemy integration requires exactly `alchemy@2.0.0-beta.85` and `@alchemy.run/cloudflare@2.0.0-beta.85`. Install both when using `@streamsy/serve/alchemy`, and replace imports from `alchemy/Cloudflare` with `@alchemy.run/cloudflare`.

Examples and tests use Effect's `SecureRandom` and `Digest` services with explicit crypto layers. Content hashes remain SHA-256 with the same bytes and lowercase hex encoding.

`expiresAt` and `Stream-Expires-At` follow Effect 4.1 `DateTime.make`, which also accepts a trailing lowercase `z` or `gmt`, such as `2028-01-01T00:00:00z`.

## @streamsy/projection@0.8.0

### The Cloudflare object host logs requests

`StreamsyObject.make` and `objectHandlers` built their web handler with `disableLogger: true`. A handler defect answered 500 and logged nothing, so the only sign of the failure was the status code.

- The object host now logs each request at INFO level when it ends, with method, URL and status.
- A failed request logs its full cause, stack included.
- Each request adds one line to Workers logs.

### New @streamsy/outbox package replaces action delivery in serve

**Breaking change:** `@streamsy/serve/action` and its sub-paths `/action/errors`, `/action/outbox`, `/action/runtime` and `/action/sql` are removed. Use `@streamsy/outbox`.

`@streamsy/outbox` is a transactional outbox for Effect. `Outbox.enqueue` writes entries in the caller's transaction, and `Outbox.drain` delivers them at least once in bounded passes. The package has no host dependencies.

- `@streamsy/outbox/memory` exports `layerMemory`. `@streamsy/outbox/sql` exports `layerSql` and `migrateOutbox` for SQLite, Postgres and MySQL. `layerSql` builds the store from the `SqlClient` in context, so `enqueue` joins the application's active transaction.
- A drain pass delivers at most `limit` entries (default 100) and returns `{ name, attempted, delivered, retried, deadLettered, more }`. `more` is true when the pass stopped at its limit.
- `OutboxBacking` is the adapter protocol behind `OutboxStore`. Its `settle(id, Settlement)` takes a `Settlement` with `Delivered`, `Retry` and `Dead` cases.
- `@streamsy/serve/cloudflare` and `@streamsy/serve/alchemy` export `OutboxWakeup.make(definition, deliver, options)`, which drains an outbox scope from a host wakeup.

SQL stores no longer create their table. Run `migrateOutbox(sql)` once at startup on every dialect, outside any transaction. Without it, store operations fail with `OutboxUnavailable`.

The new table is `streamsy_outbox`. This release does not migrate the old `streamsy_effect_outbox` table or change it. Entries still pending in that table are not delivered after the upgrade. Drain them with the previous release before you upgrade, or move them yourself.

### Create rejects invalid options and JSON with typed errors

`CreateError` gains `InvalidCreateRequest`, a minor change to the public error union. Code that exhaustively matches `CreateError` must handle the new member. The error carries `id` and `message`.

- A remote plain create HTTP 400 response now fails with `InvalidCreateRequest` and the response message instead of `InvalidForkRequest`. Responses with `stream-not-supported` still fail with `NotSupported`, and fork HTTP 400 responses still fail with `InvalidForkRequest`.
- Local and remote creates reject `ttlSeconds` combined with `expiresAt`, and reject an `expiresAt` value that `DateTime.make` cannot parse. Both fail with `InvalidCreateRequest` before storage access or an HTTP request. Local creates previously used the TTL when both were set and could create a stream that never expired for an invalid date. HTTP continues to return 400 with the same messages.
- Invalid JSON `initialData` on a plain create, including typed toolkit create, now fails with `InvalidCreateRequest` and `Invalid JSON` instead of dying with `SyntaxError`. Fork initial data fails with `InvalidForkRequest` and the same message. Append framing and its invalid JSON behavior are unchanged.

## @streamsy/projection@0.7.0

### Durable pending marks for attached projections

`Projection.attach` and `ProjectionWakeup.attach` take `durable` and `batch` options. In durable mode, the commit that writes an input also writes a pending mark for each binding it touches, in the same transaction. A binding that catches up deletes its mark by a `seq` compare, so a write during the run keeps it. After a restart, an eviction or a deploy, the runner finds the marks and runs those bindings. A failed binding defers its own mark (1 s doubling to 1 hour) and no longer puts its neighbours on backoff.

`ProjectionWakeup.attach` is durable by default. `Projection.attach` stays in memory unless you pass `durable: true`. Durable mode needs a local memory or SQL storage layer and fails at acquisition over remote storage.

Storage migration 2 adds the `streamsy_projection_pending` table. A database opened by this release cannot be opened by an older one. `Wakeups.status` reports a `deferred` count for each wakeup.

### Long checkpoint keys save on MySQL

`CheckpointStore.layer` keeps each checkpoint under a key that holds the projection id, version, generation and params JSON. MySQL stores that key in a `VARCHAR(512)` column. Before this release, a projection whose params made the key longer than 512 characters failed every checkpoint save on MySQL with `ER_DATA_TOO_LONG`, so it never advanced.

- On MySQL, SQL storage now hashes an owner record key over 512 characters to the first 447 characters, `#` and the SHA-256 hex of the full key. Two long keys that share their first 512 characters stay apart.
- A key of at most 512 characters does not change, so stored checkpoints stay readable.
- SQLite, Durable Object storage and Postgres store the key as `TEXT` and keep every key as it is, so checkpoints they already hold under long keys stay readable.
- `recordKey` from `@streamsy/projection/checkpoint` is unchanged. A custom Commit that stores records elsewhere still sees the full key and must fit it into its own store's key limit.

### Long projection producer ids are hashed

A `Commit.producer` projection, such as `Projection.wake`, appends under the producer id `<id>/v<version>/<params JSON>`. Storage refuses a producer id over 255 code points. Before this release, a binding with long params, such as a hex folder id over 113 UTF-8 bytes, failed every append with a `mutate.producer-id` storage fault and never wrote its output.

- A producer id of at most 255 code points does not change. Deployed outputs keep their producer state under it.
- A longer producer id becomes `<id>/v<version>/#<sha256>`, where the SHA-256 is the hex digest of the full id. When the projection id itself is long, the part before `#` is cut so the whole id is 255 code points. The digest uses WebCrypto (`crypto.subtle`), which Bun, Node, workerd and browsers in a secure context provide.
- A retry of a pinned unit sends the same hashed id, so the output still answers `Duplicate`.

## @streamsy/projection@0.6.0

### Projection.follow returns a Stream

**Breaking change:** `Projection.follow` now returns a `Stream` of committed cycles. Before this release, it returned a scoped `Fiber` and needed `Scope`. `Progress` now has a state type parameter, and `Projection.run` returns the same `Progress`.

A follower in the same process, such as a page, a TUI or a test, had no signal for each commit. It could only join the fiber for the end, or poll the checkpoint store. Now each element of the stream tells it what the follower committed.

- `Projection.follow(bound, options)` gives `Stream<Progress<StateValue<S>, Inputs>, E | ProjectionFault, R>`. The stream has no `Scope` requirement and forks no fiber. To run the stream is to be the writer, so run one `follow` stream per key.
- `Progress<S, Inputs>` extends `Snapshot<S, Inputs>`. It has the `state` and `offsets` that the last pass of the cycle left, and `status`, `units` and `items`. Neither `run` nor `follow` loads the checkpoint again after the cycle. `status` is `caught-up`, `limit-reached` or `source-closed`.
- The stream emits after the first cycle, also with 0 units. After that, it emits after each cycle that commits a unit or reaches `limit`, and after the last cycle when every input is closed. Then it ends. A wake that finds no input emits nothing.
- The stream is pull based. The next cycle runs only when the consumer pulls, so a slow consumer gets one element for all the input that arrived meanwhile. Use `Stream.buffer({ capacity: 1, strategy: "sliding" })` to decouple a slow consumer.
- An invalid `limit` or `repairIntervalMs` fails the stream at its first pull. Before, the `yield*` of `follow` failed.
- `Projection.run` now gives the `state` that the last pass of its cycle left. `Projection.pass` keeps its own result type, `PassResult`, with the `progress` status and no state.
- One `Projection.follow` span covers the whole stream. Each `Projection.pass` and `Projection.hint` span of the follower is a child of it.
- The wake hints, the retry of `storage-failure` and the repair interval do not change.

To migrate a caller:

```ts
Effect.gen(function* () {
  // Run to the end, as Fiber.join did.
  yield* Stream.runDrain(Projection.follow(bound));

  // Run in the background of a scope, as follow did.
  yield* Projection.follow(bound).pipe(Stream.runDrain, Effect.forkScoped);

  // Wait for an offset without a second writer.
  yield* Projection.follow(bound).pipe(
    Stream.takeUntil(({ offsets }) => offsets.input === offset),
    Stream.runLast,
  );
});
```

### Wake streams, attached projections and object links

- `Streamsy.wake<Self>()(name, template, { params })` is a State preset with `wakeCollections` and the normal State service. `WakeRow` holds `{ stream, offset, closed? }`, keyed by source id. `DurableState.materialized` and `materialize` fold State events into collection maps.
- `Projection.wake({ id, params, input, output })` uses `mapAccumBatch` and `Commit.producer` to publish source tails, closes and removals. The producer creates a missing output on its own owner. An output on another owner must exist first: its owner creates it at start with the State service's `create`. HTTP access remains mount policy.
- **Behaviour change from 0.5.0:** a close without new items gives one unit with `slice.closed`. A gone input with a checkpoint gives one final unit with `slice.gone`, then forgets the binding by default. The last `Projection.run` result or `Projection.follow` element holds the state and offsets that this final unit committed, and `Projection.read` then gives the initial state. Custom Commits need `remove` for this outcome. Live history gaps remain faults. A removal between a pin and its settle still fails with `range-unreproducible`, and the pin stays; retain history until pending units settle. `Projection.follow` already ended on close in 0.5.0; use attachment or another run for a later removal.
- **Upgrade from 0.5.0:** the checkpoint now records which inputs are closed. A 0.5.0 checkpoint has no such record, so the first run after the upgrade gives one extra unit with no items and `slice.closed` for each input that was already closed. A handler that expects items in every unit sees this unit once.
- **Breaking change:** `Storage.committed` is a scoped `PubSub` subscription to the ids of each later local commit. The subscription exists when the effect returns. Custom storage adapters must add it, or they do not compile.
- `Projection.attach(projection, { limit, retry })` runs affected bindings on Bun or Node. `ProjectionWakeup.attach(projection, options)` is acquired in a Cloudflare object scope. Both share one runner and accept a retry `Schedule`. The default schedule has no end. A custom schedule with an end stops the attachment for all bindings of that projection when the schedule ends, until the process or object restarts. Pending bindings live in memory; a restart, such as a crash, a Cloudflare eviction or a deploy, can delay work until the next source commit. Remote process commits do not appear.
- `Streamsy.followWake` and `wakeActions` compare rows with a saved cursor map and return `WakeItem` actions: `Dirty`, `Removed`, `Reset` and `Snapshot`.
- `ObjectStreams.layer(group, { objects, placement, prefix })` routes stream services through object stubs. `ObjectFetch` returns an Effect with typed HTTP client errors, preserving caller context and cancellation. Alchemy's `objectFetch` adapts its binding.
- `ObjectLink.make({ group, prefix, placement, access })` declares the internal owner routes and caller client together. Register `link.routes` and host `links`. `link.client(objects)` takes a namespace or an `ObjectFetch` and returns one `LinkClient` shape for both hosts. `StreamsyObject` takes `links: (env) => [...]`; Alchemy `objectHandlers` takes `links: [link.client(objectFetch(binding))]`. Local storage cannot also provide a linked declaration.
- **Behaviour change from 0.5.0:** public Cloudflare and Alchemy routers return 404 for paths whose first segment starts with `__`. Internal links require a `/__` prefix. Apps using root stream ids starting with `__` must rename them or use another prefix.

## @streamsy/projection@0.5.0

### Durable State control messages

**Breaking change:** the item type of a State address now includes control messages. Code that reads `type`, `key` or `headers.operation` from a State item must narrow the item first.

A State stream can now hold the control messages of the Durable State protocol: `snapshot-start`, `snapshot-end` and `reset`. Before this release, `StreamAddress.state` failed to decode a stored control. `Streams.decode` then failed the whole batch with a `DecodeFault`, and a follow or projection on that address stopped.

- `StreamAddress.state` decodes and encodes controls. The items of a `StateAddress`, a `Streamsy.state` route and `Serve.state` have the new type `StreamAddress.CollectionsEvent<C>`. That type is `CollectionsChange<C> | StateControl`. It was `CollectionsChange<C>`.
- `StreamAddress.isControl` and `StreamAddress.isChange` narrow an item. `StreamAddress.reset()`, `StreamAddress.snapshotStart()` and `StreamAddress.snapshotEnd()` make a control. Each one takes an optional `{ offset }`.
- `StreamAddress.stateControl` is the codec for one control. `StreamAddress.stateChange` stays the codec for the changes of one collection.
- `DurableState.changes` and projection outputs accept `DurableState.Entry<C>`, which is a row change or a control. A control is written unchanged. With an `offset`, a control that has no offset gets that offset.
- `Serve.state` serves stored controls as they are. It still refuses the `x-streamsy-state-reset: snapshot` request header.

To migrate a reader that folds State items, skip controls or handle them:

```ts
if (StreamAddress.isControl(item)) {
  if (item.headers.control === "reset") rows.clear();
} else if ("value" in item) rows.set(item.key, item.value);
else rows.delete(item.key);
```

## @streamsy/projection@0.4.0

### Streamsy 0.4: a new library, written in Effect

Streamsy 0.4 is a complete rewrite in [Effect](https://effect.website) 4. It shares only the name and the Durable Streams protocol with the 0.2 releases. No code or API carries over, so treat it as a new library and not as an upgrade.

Four packages ship together and share one version:

- `@streamsy/core` has the protocol, typed stream refs, stream services, a memory Layer, the HTTP app and a remote client.
- `@streamsy/storage` is new. It stores streams in SQLite on Bun and in Durable Objects.
- `@streamsy/projection` is new. It runs checkpointed projections with named stream, rows and value outputs.
- `@streamsy/serve` is new. It has HttpRouter routes, the Bun and Cloudflare hosts and action delivery.

`effect` is now a peer dependency (`^4.0.5`), so install it beside Streamsy:

```sh
bun add @streamsy/core effect
```

The guides and API reference are at [streamsy.dev](https://streamsy.dev).
