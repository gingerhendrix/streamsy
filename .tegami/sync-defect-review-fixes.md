---
packages:
  "@streamsy/sync": patch
---

## Keep optimistic rows and deadlines while a mutation is pending

A mutation that reads one stream and writes another now keeps its optimistic rows until it settles. Before, when the read stream confirmed first and no query held it, the engine stopped following that stream. The next replay read it as empty, so a row that depended on the read disappeared and `pending` turned false while the mutation still waited.

A mutation whose `confirmTimeout` passed while a held stream was offline now gets a new limit once no held stream is offline. Before, the new limit started only when that stream came back online. If the mutation's segment on that stream dropped first, the mutation could wait with no limit.

A `send` that interrupts itself while the engine is open now fails `mutate` with `MutationOutcomeUnknown`, because the write may have reached the server. Before, it failed with `SyncClosed`. Only the engine's close still ends a `send` with `SyncClosed`.

See [Errors](https://streamsy.dev/docs/sync/engine#errors).
