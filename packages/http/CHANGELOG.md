## @streamsy/http@0.21.1

### Live reads of an empty remote stream

#### Live reads of an empty stream keep one connection

`RemoteStreams` with `live: "websocket"` or `live: "sse"` now keeps one connection while a reader waits at `"-1"` on an empty stream. Before, each `readNext` at `"-1"` closed the connection and opened another with no delay, until the first message arrived. No message was lost, but the client sent hundreds of requests a second to the server.

This affected remote triggers of `Projection.attach` in 0.21.0, and `Projection.follow` with an empty remote input in 0.21.0 and earlier. Long polling and `follow` on a stream class were not affected. You do not need to change your code.

## @streamsy/http@0.21.0

### Upgrade checklist for 0.21

#### Actions to take before and during an upgrade to 0.21

Take these steps in order before you upgrade hosts or run your first `trim` or `compact`.

- **Back up SQL databases before starting 0.21.** The first open upgrades the storage schema automatically, even if you never trim or compact. SQLite (Bun, Node, Deno, and Durable Objects) and Postgres move to version 4, and MySQL moves to version 5. Older Streamsy versions refuse to open the upgraded database with a non-retryable `StorageFault` (`operation: "migration.open"`), so rolling back requires a backup. Stop older processes against the database first. See [SQL storage migrations](https://streamsy.dev/docs/reference/storage/sql-storage#sqlstoragelayer).
- **Upgrade servers before clients that send `"-1"` for appends or forks.** A server on 0.20 or older answers `Stream-Expected-Offset: -1` and `Stream-Fork-Offset: -1` with 400. Trigger cursors also start and rescan at `"-1"`, which older versions cannot read. See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes) and [Fork](https://streamsy.dev/docs/streams/create#fork).
- **Update every client before the first trim or compact.** Before you run a `trim` or a `compact` (including a State stream `compact`), update every client that reads the stream so it handles `OffsetGone` and the `stream-earliest-offset` header. A 0.20 client reports HTTP `410` as `StreamGone`, as if the stream were deleted. Update `@streamsy/sync` clients and `StateTable` hosts to 0.21 so they restart from `"-1"` automatically. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Expose `stream-earliest-offset` in browser CORS policies.** If a browser on another origin reads your streams, add `stream-earliest-offset` to `exposedHeaders` before the first trim or compact. Without it, the browser hides the header and even a 0.21 client reports a trimmed stream as deleted. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **Let triggers pass `through` before compacting their frontier stream.** A trigger keeps no rows and skips `reset`. If a trigger is behind `through` when its frontier stream is compacted, it misses deletes of removed sources and does not schedule the run that clears their outputs. See [Trigger streams](https://streamsy.dev/docs/projections/attach#trigger-streams).
- **Stay within Durable Object compact limits.** On Cloudflare Durable Objects, compact in steps of about 100,000 messages and keep a stream under about 300,000 live rows. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Let pinned projection units settle on 0.20.1.** A pin saved on 0.20.1 does not keep the slice of an input with no new items. A retry on 0.21 can therefore see `upToDate: false` where the first attempt saw `true`. Stop intake and let each binding finish its pinned unit before you upgrade.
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

If the stream already has an append, the call fails with `OffsetMismatch` and writes nothing. A saved zero offset still works as `expectedOffset`. `"now"` is not a valid `expectedOffset`. Over HTTP it answers 400, and an untyped `Writer.append` call fails with `InvalidAppendRequest`.

A projection trigger starts at `"-1"` before its first read, and `registry.rescan` resets its cursor to `"-1"`. A cursor saved as the zero offset by an older version still works, so upgrading requires no data change. An older version cannot read a saved `"-1"`, so rolling back after a rescan fails that trigger until you upgrade again.

**Breaking change:** `OffsetMismatch.expected` and `AppendOptions.expectedOffset` are now `InputOffset` (`Offset | "-1"`). Update code that reads `OffsetMismatch.expected` as an `Offset` to handle `"-1"`.

Upgrade servers before clients that send `expectedOffset: "-1"` over `RemoteStreams`. A server on 0.20 or older answers 400.

See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes).

### Trim and compact streams

#### Compact a Durable State stream

The handle of a `Streamsy.state` declaration gains `compact({ through })`. It removes the messages at or before `through` and stores a snapshot of the live rows at that offset in their place. A State stream then no longer needs to keep every historical change forever.

```ts
const { offset } = yield * workspace.head();
const { removed } = yield * workspace.compact({ through: offset });
```

A compact sets the stream's trim point, just as a trim does. A reader behind `through` receives `OffsetGone`, and a read from `"-1"` receives the snapshot followed by newer messages, yielding the same rows as the full history. Readers at or past `through` see no disruption. A `StateTable`, its runner, and a `@streamsy/sync` replica restart from `"-1"` automatically. A projection input stops with `HistoryUnavailable` unless `onOffsetGone` restarts it.

Appends can continue during a compact. A repeated call covering the same offset removes nothing (`removed: 0`). `compact` works on every storage host. It fails with the new error `InvalidTrimRequest` when `through` is not a message offset, when a snapshot is open at `through`, or when the stream is a fork or has forks. Forking a compacted stream fails with `CreateConflict`. Over `RemoteStreams`, `compact` fails with `NotSupported`, so call it in the process that owns the storage.

Keep these rules in mind before running your first compact in production (see [Compact](https://streamsy.dev/docs/streams/compact)):

- Update every client to a 0.21 version that handles `OffsetGone` first, and expose `stream-earliest-offset` in browser CORS policies.
- Let every trigger reading a frontier stream pass `through` before compacting that stream.
- A `txid` survives only for the last write of each live row.
- A handler that counts changes, was behind `through`, and restarts sees the snapshot rows as new upserts.
- A SQLite file shrinks only after a `VACUUM`. On Postgres, run `ANALYZE` after a large import and before the first compact. On Durable Objects, compact in steps of about 100,000 messages and keep streams under about 300,000 live rows.

#### Trim or custom-compact JSON, byte, and custom streams

Non-State stream handles (JSON, byte, and `Streamsy.custom`) gain two methods to remove old messages. `trim({ through })` removes all messages at or before `through`, and `compact({ through, replace })` stores the messages returned by `replace` in their place.

```ts
yield * weather.trim({ through });

// Keep only finished job messages.
yield * jobs.compact({ through, replace: Stream.filter(({ item }) => item.kind === "finished") });
```

`replace` receives each old message as a `Streamsy.Stored` value carrying `item` and `offset`. Returning that `Streamsy.Stored` value copies the message byte for byte in storage, while returning `{ item }` writes a new message. `replace` can run more than once if another trim or compact commits first, so it must have no side effects. Streamsy does not define message age, so your application chooses `through`. [Trim](https://streamsy.dev/docs/streams/trim) shows a fold that tracks daily cutoffs from timestamps in messages.

A reader behind the cut receives `OffsetGone` and starts again from `"-1"`. A stream that is a fork or has forks cannot be trimmed, and a trimmed stream cannot be forked. Over `RemoteStreams`, both `trim` and `compact` fail with `NotSupported`, so call them in the process that owns the storage.

#### Reader, projection, `StateTable`, and transport behavior

- **Projections:** Set `onOffsetGone: { weather: "restart" }` on a declaration to read that input from `"-1"` again after a trim or compact. The slice then has `from: "-1"`, and saved fold state stays. The default (`"fail"`) stops the binding with `HistoryUnavailable`. See [Inputs behind a trim](https://streamsy.dev/docs/projections/run#inputs-behind-a-trim).
- **Pinned retries:** Let pinned projection units settle before you trim or compact their input. A retry of a pinned unit whose messages a trim or compact removed can fail with `RangeUnreproducible`.
- **`StateTable` snapshots:** A `StateTable` runner unit that reads a `reset` (from a compact or appended by your application) now applies the rest of the stream in the same transaction, matching `table.sync()`. Readers move from the old rows to the current rows in one step and never see partial snapshot rows. That transaction takes longer when many messages follow the `reset`, and `table.offset()` can move ahead of the runner's checkpoint until the runner reads the same messages.
- **Remote triggers:** A remote trigger whose trigger stream was trimmed logs a warning and reads from `"-1"` instead of stopping.
- **HTTP caching:** Catch-up reads from the start now return `cache-control: private, no-cache` (or `public, no-cache`) instead of `max-age=60`, so caches revalidate with `etag`. The `etag` of a read from the start changes with each trim or compact, so a cache that revalidates after one gets the new page. Other pages keep their cache lifetimes and their `etag`.
- **WebSockets:** A live socket behind a trim or compact closes with `4100`, and the client gets `OffsetGone` on its follow-up HTTP read.

#### Protocol and storage adapter changes

**Breaking change:** This affects only code that implements the protocol or a storage adapter directly.

- A custom `Writer` must add `compact`, `trim`, and `replace`. Each can fail with `NotSupported`.
- A custom `StorageShape` must store the optional `horizon` field on stream records and handle the new `ReplacePrefix` operation in `mutate` (checking `expectedCreatedAt` and `expectedHorizon`, and setting `horizon` to the trim point of `through`). Add the new cases to exhaustive matches on `Operation`, `OperationResult`, and `MutationRejected.reason`.

See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).

### Start remote State readers from a snapshot

#### Start a remote State reader from the current rows

A remote reader starting a Durable State stream from the beginning can now receive the current rows in one response instead of replaying the full history. After that response, it follows the stream as before. Storage does not change.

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

Before, each projection read renewed a sliding-TTL input, and that renewal commit woke the attached binding again in a loop. Now a binding runs once per write and goes idle. Because projections observe their inputs without keeping them alive, an input read only by projections expires when its TTL runs out. A client must read it with renewal or append to it to keep it alive. Over HTTP, projection reads send `Stream-Touch: false` (an older server ignores the header and still renews the TTL). No code changes are needed.

See [Attach a projection](https://streamsy.dev/docs/projections/attach).

### HTTP server, remote client, and codemod fixes

#### WebSockets, long-poll caching, preflight headers, and codemod

- **Failed WebSocket frame reader ends the read:** With `live: "websocket"`, if the background WebSocket reader stopped on an unexpected error, `RemoteStreams` kept returning empty timed-out batches every 30 s. The stream then looked idle. Reads now fail with a retryable `TransportFault`, and the next read opens a new socket.
- **Idle long-poll timeouts skip redundant `HEAD` requests:** Before, `RemoteStreams` sent a `HEAD` after every timed-out `204` long poll to recover the stream's `Content-Type`. The Layer now caches the content type seen from `head`, `read`, `create`, `fork`, and `readNext`, and reuses it across long-poll and SSE reads. The cache holds up to 1,024 streams and evicts the oldest entry. `remove`, `404`, and `410` evict the entry, and `HEAD` is sent only when no type is cached.
- **Preflight allows fork headers and `Http.get` drains rejected bodies:** The `OPTIONS` preflight of `Http.routes` now includes `Stream-Forked-From`, `Stream-Fork-Offset`, and `Stream-Fork-Sub-Offset` in `access-control-allow-headers`. Cross-origin browsers can now send fork `PUT` requests without custom preflight middleware. `Http.get` also drains unread request bodies before answering `405` on methods other than `GET` or `HEAD`, keeping HTTP/1.1 connections reusable. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **0.18 codemod keeps `@streamsy/serve` when subpaths are imported:** `scripts/codemods/0.18-http.ts` now keeps `@streamsy/serve` in `package.json` while any file in that folder still imports a subpath, such as `@streamsy/serve/cloudflare` or `@streamsy/serve/alchemy`. Before, it checked only `@streamsy/serve` and `@streamsy/serve/contract`.

## @streamsy/http@0.20.0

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

## @streamsy/http@0.19.0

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

## @streamsy/http@0.18.0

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
