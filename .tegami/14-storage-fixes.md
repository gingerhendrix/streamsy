---
subject: SQL and Bun storage fixes
packages:
  "@streamsy/storage": patch
---

## Client transforms, corrupt rows, and SQLite URI validation

- **SQL storage ignores client name transforms and `SafeIntegers`:** Before, a SQL storage Layer inherited `SqlClient` options such as `transformResultNames: String.snakeToCamel` or `SqlClient.SafeIntegers`. That caused `append` and `head` to die or `CheckpointStore.compareAndSet` to lose records. Streamsy storage, `StateTable`, and Views now read and write their own tables without the client's name transforms and read their own integers as numbers. The exposed `SqlClient` keeps your settings for application queries.
- **Corrupt stored rows and SQLite open errors fail with `StorageFault`:** Before, corrupt rows in `streamsy_streams` or `streamsy_producers`, a cyclic fork lineage, or a `BunStorage` open `SqlError` without a SQLite error code died with an untyped defect. All of these now fail with a non-retryable `StorageFault` so `Effect.catchTag("StorageFault", ...)` catches them. The fault includes the calling operation name (such as `record`, `changes`, `nextExpiry`, or `migration.open`) and the table name for corrupt rows.
- **`BunStorage` rejects SQLite URI filenames:** Before, passing a `file:` URI such as `file:data/shop.sqlite?cache=shared` to `BunStorage.layer` or `BunStorage.layerProtocol` created a literal `file:` directory while opening the URI as another database. Filenames starting with `file:` now fail the Layer build with a non-retryable `StorageFault` (`operation: "migration.open"`) before creating any directory or file. Pass a file path or `":memory:"` instead. See [SQLite](https://streamsy.dev/docs/storage/sqlite#bun).
