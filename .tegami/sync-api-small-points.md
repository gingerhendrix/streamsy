---
packages:
  "@streamsy/sync": patch
---

## `error` is optional on `Sync.mutation`, and two types have public names

`Sync.mutation` no longer needs `error` for a mutation that the server never refuses. It defaults to `Schema.Never`, as its type parameter already did, and the returned mutation's `error` is `Schema.Never`.

`Sync.StreamFaultReason` names the type of `SyncStreamFault.reason`, and is also its schema. `Sync.EngineService` names the service of `Sync.Engine`, the same type as `Sync.Engine["Service"]`.

`Sync.EntryHandle`, `Options.linger` and `Options.retry.follow` now have doc comments.

See [Sync reference](https://streamsy.dev/docs/reference/sync).
