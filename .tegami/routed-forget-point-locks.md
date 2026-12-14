---
packages:
  "@streamsy/core": patch
  "@streamsy/storage": patch
  "@streamsy/projection": patch
---

## A routed first unit no longer waits on a neighbouring binding's lock on MySQL

The first unit of a routed binding, with no checkpoint, lists the binding's route records to mark them forgotten. On MySQL that listing used `FOR UPDATE` on the record range, and InnoDB also locked the first row past the range, such as another binding's checkpoint or route record. The unit then waited on any transaction that held that row, for example an in-transaction `Projection.bindings` listing. Now the unit lists the route records without locks, then reads each one by its key, which locks only that row, and marks it forgotten only when it still exists. A route record that a concurrent `Projection.retire` or `Projection.drop` deleted is no longer written back as a forgotten record. The first unit costs one point read for each route record of the binding, in addition to the listing.

`OwnerRecordsApi.list` and `EncodedStore.list` take an optional `{ lock: false }`, which lists without locks on MySQL. `RouteRecords.forget` takes `pointLocks: true`, which uses it. Every other listing keeps its locks.
