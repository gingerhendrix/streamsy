---
packages:
  "@streamsy/core": minor
  "@streamsy/http": minor
  "@streamsy/projection": minor
  "@streamsy/sync": minor
---

## Reads can fail with `OffsetGone`, and `ZERO_OFFSET` is no longer public

`OffsetGone` says that a stream still exists but no longer has all the messages after the offset that you read from. It has the stream `id`, your `offset`, and `earliest`, the lowest offset that a read can still continue from. Read from `"-1"` to start again with the messages that are left. A retry at the same offset fails again.

```ts
const items = orders
  .read({ offset: saved })
  .pipe(Stream.catchTag("OffsetGone", () => orders.read({ offset: "-1" })));
```

A reader gets it after a [trim](https://streamsy.dev/docs/streams/trim) or a [compact](https://streamsy.dev/docs/streams/compact) that removed messages it did not read. The `compact` of a State stream causes it too.

- **HTTP:** the answer is `410` with the header `Stream-Earliest-Offset` and `cache-control: no-store`. A `410` without the header still means that the stream was deleted. `RemoteStreams` reports the two as `OffsetGone` and `StreamGone`. An older client reports both as `StreamGone`.
- **Projections:** an input that fails with `OffsetGone` stops its binding with `ProjectionFault` and reason `HistoryUnavailable`, unless `onOffsetGone` restarts it. The checkpoint stays.
- **Sync:** a follower that gets `OffsetGone` starts again from `"-1"` on the same replica. The same trim point twice in a row ends it with `SyncStreamFault`.
- **`StateTable`:** `sync()` and the table runner start again from `"-1"` in one transaction.

**Breaking change:** `ReadError`, `ReadNextError`, `ReadFailure`, `FollowFailure` and `Sync.StreamFaultReason` include `OffsetGone`. Add a case to each exhaustive match over them.

**Breaking change:** `@streamsy/core` no longer exports `ZERO_OFFSET`. Use `"-1"` in its place:

| Before                                           | After                                     |
| ------------------------------------------------ | ----------------------------------------- |
| `read({ offset: ZERO_OFFSET })`                  | `read({ offset: "-1" })`                  |
| `append(items, { expectedOffset: ZERO_OFFSET })` | `append(items, { expectedOffset: "-1" })` |
| `fork(source, { forkOffset: ZERO_OFFSET })`      | `fork(source, { forkOffset: "-1" })`      |
| A cursor before the first read                   | `"-1"`, with the type `InputOffset`       |

`forkOffset: "-1"` is new and makes an empty child. Over HTTP, send `Stream-Fork-Offset: -1`. A repeated create matches with either spelling. Upgrade the server before a client that sends it, because an older server answers 400.

To check that a stream is empty, read one page from `"-1"`. If you compare with a tail, use the `offset` that `head` or `create` returned. A saved zero offset still works.

See [Read errors](https://streamsy.dev/docs/streams/read#errors) and [Fork](https://streamsy.dev/docs/streams/create#fork).
