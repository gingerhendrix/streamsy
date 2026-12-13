---
packages:
  "@streamsy/storage": patch
---

## SQL storage ignores the client's name transforms and SafeIntegers

A SQL storage layer used the app's `SqlClient` options for its own tables. With `transformResultNames: String.snakeToCamel`, `append` died with a `SchemaError`, and `CheckpointStore.compareAndSet` reported success while the next `load` found no record. With `SqlClient.SafeIntegers` set on the calling fiber, `head()` died on a `closed` value of `0n`. Storage now reads and writes its tables without the client's name transforms and reads its own integers as numbers. The `SqlClient` the layer exposes keeps your transforms for your own queries. `StateTable` and views on the same owner also use the untransformed client. No code changes are needed.
