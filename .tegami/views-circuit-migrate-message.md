---
packages:
  "@streamsy/views": patch
---

## A circuit without `View.migrate` says so

A `View.circuit` unit on a SQL owner whose operator tables were never created failed with a `ProjectionFault` whose `StorageFault` said only "Cannot update circuit state". The message now says that the operator tables do not exist and to run `View.migrate` at host startup. This holds on SQLite, Postgres and MySQL. The fault, its reason, its `operation` and `isRetryable` are unchanged. Other SQL errors keep the old message.
