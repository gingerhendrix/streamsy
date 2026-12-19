---
subject: Optional `error` on `Sync.mutation` and exported Sync types
packages:
  "@streamsy/sync": patch
---

## Optional `error` on `Sync.mutation` and public type names

- **`Sync.mutation` makes `error` optional:** Mutations that the server never refuses no longer need to pass `error`. It defaults to `Schema.Never`, matching its type parameter.
- **New public type names:** `Sync.StreamFaultReason` names the type and schema of `SyncStreamFault.reason`, and `Sync.EngineService` names the service interface of `Sync.Engine` (`Sync.Engine["Service"]`).
- **Doc comments:** `Sync.EntryHandle`, `Options.linger`, and `Options.retry.follow` now include doc comments.

See [Sync reference](https://streamsy.dev/docs/reference/sync).
