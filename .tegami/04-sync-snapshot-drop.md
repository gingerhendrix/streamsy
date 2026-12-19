---
subject: Sync drops optimistic writes on reset or snapshot
packages:
  "@streamsy/sync": minor
---

## Optimistic writes drop when a stream is reset or gets a snapshot

**Breaking change:** A pending optimistic write no longer stays visible across a `reset` or a completed snapshot. When a State stream delivers either one, the engine drops the optimistic writes of every pending mutation that read or wrote that stream, including its writes on other streams.

`mutate` then depends only on the server's answer. It succeeds at once if the server already accepted the write, instead of waiting for a confirmation that the snapshot replaced and failing with `MutationUnconfirmed`. A mutation that is still in flight waits for its answer, then succeeds or fails with it.

No code changes are required. If the new rows do not hold the write yet, its row disappears until the write arrives as an ordinary change.

See [Snapshots and resets](https://streamsy.dev/docs/sync/engine#snapshots-and-resets).
