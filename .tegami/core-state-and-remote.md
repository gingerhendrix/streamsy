---
packages:
  "@streamsy/core": minor
---

## Read a subset of State collections

**Breaking change:** Typed State readers now skip well-formed changes to collections they do not declare instead of failing with `DecodeFault`. `read` and `follow` still advance `nextOffset` on pages where every change in the batch is skipped.

Set `strict: true` in `Streamsy.state` or `StreamAddress.state` options to keep failing undeclared collection changes with `DecodeFault`. See [Read and fold rows](https://streamsy.dev/docs/streams/durable-state#read-and-fold-rows).

## Unified frontiers, confirmation tokens, and wake-to-frontier rename

**Breaking change:** `Streamsy.WakeRow` is removed and wake streams are renamed to **frontier streams**—a State stream whose single `stream` collection is `Streamsy.frontier`. In Streamsy, "wake" now refers strictly to host deadline scheduling (`Wakeup`, `Projection.wakeAt`).

- **`Streamsy.Frontier` and `Streamsy.frontier`:** A frontier row (`{ stream, offset, closed? }`) records how far a stream reflects an upstream source (`closed: true` marks a closed source). Add `Streamsy.frontier` (`{ schema: Streamsy.Frontier, key: "stream" }`) to any State declaration under any collection name to keep frontier rows beside data rows—`@streamsy/postgres-cdc`, projections with a `frontier` option, and `View.circuit` with a `frontier` option write them automatically.
- **`Streamsy.Token` and `Streamsy.token`:** Use `Streamsy.token(address, appendResult)` after an append to return a `{ stream, offset }` confirmation token, and `Streamsy.Token` to declare it in a response schema.
- **Renamed wake exports:**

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

- **Wire compatibility:** Stored State `type` remains `"stream"`, so existing wake streams decode unchanged with no data migration.
- **Plain string fields:** `stream` and `offset` decode as plain strings rather than branded `StreamId`/`Offset`, so non-Streamsy offsets such as Postgres LSNs decode cleanly (`FrontierItem` still exposes a branded `StreamId`).
- **`awaitFrontier` on any State class:** `awaitFrontier` accepts either a frontier stream or any State class with one `Streamsy.frontier` collection (skipping other collections), and throws `RangeError` otherwise. `followFrontier` remains for frontiers of Streamsy streams because each `Dirty` item names a stream to read.

See [Frontier rows](https://streamsy.dev/docs/streams/durable-state#frontier-rows), [Frontier streams](https://streamsy.dev/docs/streams/frontier), [`Streamsy.Frontier`](https://streamsy.dev/docs/reference/core/streamsy#streamsyfrontier-and-streamsyfrontier), [`Streamsy.Token`](https://streamsy.dev/docs/reference/core/streamsy#streamsytoken-and-streamsytoken), and the [frontier reference](https://streamsy.dev/docs/reference/core/frontier). `/docs/streams/wake` and `/docs/reference/core/wake` redirect there.

## Follow remote streams over SSE

Set `live: "sse"` on `RemoteStreams.layer` or `RemoteStreams.layerProtocol` to reuse a scoped Server-Sent Events connection across live `readNext` calls. The layer serializes same-stream reads, reconnects from the requested offset after EOF or transport failure, and closes idle connections. Long-poll remains the default. See [Live reads over SSE](https://streamsy.dev/docs/servers/remote#live-reads-over-sse).

## Tell a redelivered append from a conflict with `AppendConflict.reason`

`AppendConflict` adds an optional `reason`: `"sequence"` when `Stream-Seq` does not sort after the last one, and `"content-type"` when the content type differs. A writer retrying with the same `Stream-Seq` can treat `"sequence"` as a duplicate.

Streamsy HTTP servers emit this reason in the new `stream-conflict-reason` response header on 409 responses, and `RemoteStreams` decodes it back (responses without the header leave `reason` absent). The header is recorded in the frozen wire fixture; if your server sets CORS headers, expose `stream-conflict-reason`. See [`AppendConflict`](https://streamsy.dev/docs/reference/core/errors#appendconflict).
