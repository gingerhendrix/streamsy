---
packages:
  "@streamsy/storage": patch
---

## Corrupt stored rows and SQLite open errors fail with a `StorageFault`

A corrupt row in `streamsy_messages` already failed with a typed `StorageFault`. A corrupt row in `streamsy_streams` or `streamsy_producers`, or a fork lineage that loops back on itself, died with an untyped defect instead, so `Effect.catchTag("StorageFault", ...)` could not catch it. These now fail with a non-retryable `StorageFault` too. Its operation is that of the call that read the row, such as `record`, `changes` or `nextExpiry`, and its message names the table.

`BunStorage` also turned a `SqlError` from opening the database into a defect when the error carried no SQLite code. It now fails with a `StorageFault` with operation `migration.open`, as other open errors do. No code changes are needed.
