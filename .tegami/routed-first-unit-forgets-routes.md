---
packages:
  "@streamsy/projection": patch
---

## A rebuild no longer appends to a routed stream of an earlier run

After `Projection.forget` with a bare key, or `CheckpointStore.remove`, the route records of a routed binding stayed live. The rebuild's `open` trusted them and appended to streams that still held the old run's rows. Now the first unit of a routed binding with no checkpoint marks the binding's route records forgotten before its handler runs, in the same transaction. `open` then reclaims a stream only when it is empty and open, and fails the unit with `OutputRejected` otherwise. Remove those streams, or raise `generation`, to rebuild. The first unit costs one extra listing of the binding's route records.
