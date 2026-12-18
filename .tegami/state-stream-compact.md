---
packages:
  "@streamsy/core": minor
  "@streamsy/storage": minor
  "@streamsy/http": minor
  "@streamsy/projection": minor
---

## Compact a State stream

The handle of a `Streamsy.state` declaration has a new method, `compact({ through })`. It removes the messages at or before the offset `through` and stores a snapshot of the rows at that offset in their place, so a State stream no longer has to keep every change for ever.

```ts
const { offset } = yield * workspace.head();
const { removed } = yield * workspace.compact({ through: offset });
```

A compact sets the trim point of the stream, as a trim does. A reader that is behind `through` gets `OffsetGone`, and a read from `"-1"` gets the snapshot and then the later messages, with the same rows as the full history. Later readers see nothing. A `StateTable`, its runner and a `@streamsy/sync` replica start again from `"-1"` by themselves. A projection input stops with `HistoryUnavailable` unless `onOffsetGone` restarts it. Appends can continue during a compact, and a repeated call removes nothing. `compact` works on every storage host. It fails with the new error `InvalidTrimRequest` when `through` is not the offset of a message, when a snapshot is open there, or when the stream has a fork or is one. A `fork` of a compacted stream fails with `CreateConflict`. Over `RemoteStreams`, `compact` fails with `NotSupported`, so call it in the process that owns the storage.

Before the first compact in production, read [Compact](https://streamsy.dev/docs/streams/compact):

- Update every client to a version that knows `OffsetGone` before the first compact, not only before the first trim. An older client that is behind the compact reports the HTTP `410` as `StreamGone`, as if the stream were deleted. A `@streamsy/sync` client needs the version that starts again from `"-1"`.
- A `txid` survives only for the last write of each live row.
- A handler that counts changes, was behind `through`, and restarts, sees the rows of the snapshot as new upserts.
- A SQLite file shrinks only after a `VACUUM`.

A projection that retries a pinned unit now fails with `RangeUnreproducible` when a compact removed a message of the unit. A unit that starts at an offset finds it through `OffsetGone`. For a unit that starts at `"-1"`, the checkpoint stores the trim point of the input. Earlier versions ignore that field, and pins without it still load. Such a unit over `RemoteStreams` has no such check.

**Breaking change:** this affects only code that implements the protocol or storage itself. A custom `Writer` must add `compact`, and it can fail with `NotSupported`. A custom `StorageShape` must handle the new operation `ReplacePrefix` in `mutate`, with its preconditions `expectedCreatedAt` and `expectedHorizon`, and set the trim point of every replace, and an exhaustive match on `Operation`, `OperationResult` or `MutationRejected.reason` must add the new cases. See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).
