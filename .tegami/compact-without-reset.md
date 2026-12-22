---
subject: Compact without a stored reset
packages:
  "@streamsy/core": patch
---

## A State `compact` no longer stores a `reset`

`compact` on a `Streamsy.state` handle now stores a `snapshot-start`, the last upsert of each live row and a `snapshot-end`. Version 0.21.0 stored a `reset` before them. A new `createStreamDB` from `@durable-streams/state` 0.3.2 failed on that `reset` with `No pending sync transaction to write to`. It now loads a compacted stream.

- **Streams that 0.21.0 compacted keep their `reset`.** Streamsy readers still apply it. To remove it, append to the stream and run `compact` again with a later `through`. A repeated call with the same `through` changes nothing.
- **A handler that keeps rows and sets `onOffsetGone: "restart"` must apply `snapshot-start` and `snapshot-end`.** At `snapshot-end`, drop each row that has no upsert since `snapshot-start`. A handler that clears its rows only at a `reset` now keeps rows that were deleted before the compact. See [Inputs behind a trim](https://streamsy.dev/docs/projections/run#inputs-behind-a-trim).
- **The runner of a new `StateTable` commits a compacted stream page by page.** The `reset` made it apply the whole stream in one transaction. Call `table.sync()` before you start the runner to keep that. A table that is behind a compact still moves from the old rows to the current rows in one transaction.
- **`Frontier.follow` gives `Snapshot` in place of `Reset` for a compacted frontier stream.** Drop each stream that `streams` does not hold.

A `createStreamDB` that is behind a compact still stops on the `410`, so open a new one. `DurableState.reset()` and `StateTable.reset` are unchanged.
