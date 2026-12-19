---
subject: Routed projection rebuilds and unlocked record listing
packages:
  "@streamsy/core": patch
  "@streamsy/storage": patch
  "@streamsy/projection": patch
---

## Routed rebuilds no longer append to streams from an earlier run

After `Projection.forget` with a bare key or `CheckpointStore.remove`, route records of a routed binding stayed live, so a rebuild could append to streams that still held rows from the old run. The first unit of a routed binding with no checkpoint now marks the binding's existing route records forgotten before the handler runs, in the same transaction. `open` then reclaims a stream only when it is empty and open, and fails with `OutputRejected` otherwise. Remove those streams or raise `generation` to rebuild.

On MySQL, forgetting stale route records reads the list without a range lock and locks each existing record by key, so a first unit does not wait on neighbouring bindings or recreate a record deleted by a concurrent `Projection.retire` or `Projection.drop`.

To support this, `OwnerRecordsApi.list` and `EncodedStore.list` accept an optional `{ lock: false }` (which lists without locks on MySQL), and `RouteRecords.forget` accepts `pointLocks: true`. All other listings keep their locks.
