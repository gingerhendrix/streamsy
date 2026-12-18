---
packages:
  "@streamsy/sync": minor
---

## Optimistic writes drop when a stream is reset or gets a snapshot

**Breaking change:** a pending optimistic write no longer stays visible across a `reset` or a completed snapshot. When a State stream delivers one, the engine drops the optimistic writes of every pending mutation that read or wrote that stream, including its writes on other streams.

`mutate` then depends only on the server's answer. It succeeds at once if the server already accepted the write. Before, it could wait for a confirmation that the snapshot replaced, and fail with `MutationUnconfirmed`. A mutation that is still in flight waits for its answer, then succeeds or fails with it.

You do not need to change your code. If the new rows do not hold the write yet, its row disappears until the write arrives as an ordinary change.

See [Snapshots and resets](https://streamsy.dev/docs/sync/engine#snapshots-and-resets).
