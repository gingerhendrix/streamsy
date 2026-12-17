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

A reader that is behind `through` gets the snapshot and then the later messages, and ends with the same rows as before. Later readers see nothing. Appends can continue during a compact, and a repeated call removes nothing. `compact` works on every storage host. It fails with the new error `InvalidTrimRequest` when `through` is not the offset of a message, when a snapshot is open there, or when the stream has a fork or is one. A `fork` of a compacted stream fails with `CreateConflict`. Over `RemoteStreams`, `compact` fails with `NotSupported`, so call it in the process that owns the storage.

Before the first compact in production, read [Compact](https://streamsy.dev/docs/streams/compact):

- A `txid` survives only for the last write of each live row.
- A handler that counts changes, and was behind `through`, sees the rows of the snapshot as new upserts.
- A SQLite file shrinks only after a `VACUUM`.
- Release the `@streamsy/sync` version that drops optimistic writes at a snapshot to your clients first.

A projection that retries a pinned unit now fails with `RangeUnreproducible` when a compact removed a message of the unit. The checkpoint stores the offset of the first message of a pinned unit for this. Earlier versions ignore that field, and pins without it still load. An input over `RemoteStreams` has no such check.

**Breaking change:** this affects only code that implements the protocol or storage itself. A custom `Writer` must add `compact`, and it can fail with `NotSupported`. A custom `StorageShape` must handle the new operation `ReplacePrefix` in `mutate`, with its preconditions `expectedCreatedAt`, `expectedOldest` and `expectedHorizon`, and an exhaustive match on `Operation`, `OperationResult` or `MutationRejected.reason` must add the new cases. See [Replace a prefix](https://streamsy.dev/docs/storage/adapter#replace-a-prefix).
