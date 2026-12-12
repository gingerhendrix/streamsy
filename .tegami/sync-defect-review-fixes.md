---
packages:
  "@streamsy/sync": patch
---

## Keep optimistic rows and `pending` when a mutation reads another stream

A mutation that reads one stream and writes another now keeps its optimistic rows until it settles. Query results also keep `pending` true until the mutation settles. Before, a row that depended on the read could disappear and `pending` turned false while the mutation still waited.

You do not need to change your code.

See [Mutations](https://streamsy.dev/docs/sync/engine#mutations).

## Give an overdue mutation a new `confirmTimeout` limit

A mutation's `confirmTimeout` can pass while a stream it waits on is offline. Once no such stream is offline, the mutation now gets a new limit. Before, it could wait with no limit.

You do not need to change your code.

See [Time limit](https://streamsy.dev/docs/sync/engine#time-limit).

## Fail an interrupted `send` with `MutationOutcomeUnknown` while the engine is open

If `send` is interrupted while the engine is open, `mutate` now fails with `MutationOutcomeUnknown`. The write may have reached the server. Before, it failed with `SyncClosed`. Only closing the engine still ends a `send` with `SyncClosed`.

If you catch `SyncClosed` around `mutate`, handle `MutationOutcomeUnknown` as well.

See [Errors](https://streamsy.dev/docs/sync/engine#errors).
