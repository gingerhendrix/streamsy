---
subject: OffsetGone, start offset "-1", and ZERO_OFFSET removal
packages:
  "@streamsy/core": minor
  "@streamsy/http": minor
  "@streamsy/projection": minor
  "@streamsy/sync": minor
---

## Reads can fail with `OffsetGone`, and `ZERO_OFFSET` is no longer public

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

## `"-1"` is the start of a stream for appends and trigger cursors

Pass `expectedOffset: "-1"` to append only when nothing was ever appended to the stream. Over HTTP, send `Stream-Expected-Offset: -1`.

```ts
yield * orders.append([{ type: "opened" }], { expectedOffset: "-1" });
```

If the stream already has an append, the call fails with `OffsetMismatch` and writes nothing. A saved zero offset still works as `expectedOffset`. `"now"` is not a valid `expectedOffset`. Over HTTP it answers 400, and an untyped `Writer.append` call fails with `InvalidAppendRequest`.

A projection trigger starts at `"-1"` before its first read, and `registry.rescan` resets its cursor to `"-1"`. A cursor saved as the zero offset by an older version still works, so upgrading requires no data change. An older version cannot read a saved `"-1"`, so rolling back after a rescan fails that trigger until you upgrade again.

**Breaking change:** `OffsetMismatch.expected` and `AppendOptions.expectedOffset` are now `InputOffset` (`Offset | "-1"`). Update code that reads `OffsetMismatch.expected` as an `Offset` to handle `"-1"`.

Upgrade servers before clients that send `expectedOffset: "-1"` over `RemoteStreams`. A server on 0.20 or older answers 400.

See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes).
