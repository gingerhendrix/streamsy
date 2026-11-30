---
packages:
  "@streamsy/core": minor
---

## Read a subset of State collections

**Breaking change:** Typed State readers now skip well-formed changes to collections they do not declare instead of failing with `DecodeFault`. `read` and `follow` still advance `nextOffset` on pages where every change in the batch is skipped.

Set `strict: true` in `Streamsy.state` or `StreamAddress.state` options to keep failing undeclared collection changes with `DecodeFault`. See [Read and fold rows](https://streamsy.dev/docs/streams/durable-state#read-and-fold-rows).

## Record source positions with `Streamsy.Frontier` and `Streamsy.Token`

- **`Streamsy.Frontier` and `Streamsy.frontier`:** A frontier row, `{ stream, offset, closed? }`, says how far a stream reflects a source. Add `Streamsy.frontier` (`{ schema: Streamsy.Frontier, key: "stream" }`) to a State declaration's collections under any name to keep frontier rows beside data rows. `closed: true` marks a closed source, and a row for an open source leaves it out. `@streamsy/postgres-cdc`, projections with a `frontier` option, and `View.circuit` with a `frontier` option write these rows automatically.
- **`Streamsy.Token` and `Streamsy.token`:** Use `Streamsy.token(address, appendResult)` after an append to return a `{ stream, offset }` confirmation token, and `Streamsy.Token` to declare it in a response schema.

See [Frontier rows](https://streamsy.dev/docs/streams/durable-state#frontier-rows), [`Streamsy.Frontier`](https://streamsy.dev/docs/reference/core/streamsy#streamsyfrontier-and-streamsyfrontier), and [`Streamsy.Token`](https://streamsy.dev/docs/reference/core/streamsy#streamsytoken-and-streamsytoken).

## Rename wake streams to frontier streams

**Breaking change:** A wake stream holds frontier rows, so it is now a frontier stream: a State stream whose one `stream` collection is `Streamsy.frontier`. `Streamsy.WakeRow` is removed, and every wake stream export takes a frontier name. In Streamsy, wake now only means that a host runs code at a deadline, as in `Wakeup` and `Projection.wakeAt`.

| Before (0.15)                                                | After (0.16)                                                                 |
| ------------------------------------------------------------ | ---------------------------------------------------------------------------- |
| `Streamsy.wake`                                              | `Streamsy.frontierStream`                                                    |
| `Streamsy.WakeRow`                                           | `Streamsy.Frontier`                                                          |
| `Streamsy.wakeCollections`, `Streamsy.WakeCollections`       | `Streamsy.frontierStreamCollections`, `Streamsy.FrontierStreamCollections`   |
| `Streamsy.WakeEvent`, `WakeMessage`, `WakeItem`, `WakeBatch` | `Streamsy.FrontierEvent`, `FrontierMessage`, `FrontierItem`, `FrontierBatch` |
| `Streamsy.wakeActions`, `WakeActions`, `WakeActionsOptions`  | `Streamsy.frontierActions`, `FrontierActions`, `FrontierActionsOptions`      |
| `Streamsy.followWake`, `FollowWakeOptions`                   | `Streamsy.followFrontier`, `FollowFrontierOptions`                           |
| `Streamsy.awaitWake`, `AwaitWakeOptions`                     | `Streamsy.awaitFrontier`, `AwaitFrontierOptions`                             |

```ts
// Before
class UserWake extends Streamsy.wake<UserWake>()("App/UserWake", "users/:user/wake", {
  params: { user: Schema.String },
}) {}
yield * Streamsy.awaitWake(UserWake, params, { stream, offset });

// After
class UserFrontier extends Streamsy.frontierStream<UserFrontier>()(
  "App/UserFrontier",
  "users/:user/wake",
  {
    params: { user: Schema.String },
  },
) {}
yield * Streamsy.awaitFrontier(UserFrontier, params, { stream, offset });
```

- **Stored streams:** The State `type` stays `stream`, so existing wake streams decode unchanged and no data migrates.
- **Plain strings:** The `stream` and `offset` of a row decode as plain strings, not as the `StreamId` and `Offset` brands of `WakeRow`. A row with an offset that is not a Streamsy offset, such as a Postgres LSN, now decodes. `FrontierItem` still gives a branded `StreamId`.
- **`awaitFrontier` on any State class:** `awaitFrontier` also accepts a State class with one `Streamsy.frontier` collection, found by schema identity, and skips the other collections. It throws a `RangeError` for any other class. `followFrontier` is for frontiers of Streamsy streams, because each `Dirty` item names a stream to read.

See [Frontier streams](https://streamsy.dev/docs/streams/frontier) and the [reference](https://streamsy.dev/docs/reference/core/frontier). `/docs/streams/wake` and `/docs/reference/core/wake` redirect there.

## Follow remote streams over SSE

Set `live: "sse"` on `RemoteStreams.layer` or `RemoteStreams.layerProtocol` to reuse a scoped Server-Sent Events connection across live `readNext` calls. The layer serializes same-stream reads, reconnects from the requested offset after EOF or transport failure, and closes idle connections. Long-poll remains the default. See [Live reads over SSE](https://streamsy.dev/docs/servers/remote#live-reads-over-sse).

## Tell a redelivered append from a conflict with `AppendConflict.reason`

`AppendConflict` adds an optional `reason`: `"sequence"` when `Stream-Seq` does not sort after the last one, and `"content-type"` when the content type differs. A writer retrying with the same `Stream-Seq` can treat `"sequence"` as a duplicate.

Streamsy HTTP servers emit this reason in the new `stream-conflict-reason` response header on 409 responses, and `RemoteStreams` decodes it back (responses without the header leave `reason` absent). The header is recorded in the frozen wire fixture; if your server sets CORS headers, expose `stream-conflict-reason`. See [`AppendConflict`](https://streamsy.dev/docs/reference/core/errors#appendconflict).
