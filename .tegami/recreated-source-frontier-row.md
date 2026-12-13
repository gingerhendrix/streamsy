---
packages:
  "@streamsy/projection": patch
---

## A re-created source writes its frontier row again

A binding forgets itself after its input is gone. When the source stream was created again under the same id, the next binding started at producer sequence 0 under the same producer id and epoch. The frontier stream already held that sequence from the earlier binding and answered `Duplicate`, so the re-created source got no frontier row, both through the `frontier` option and through `Projection.frontier`. The producer path now treats a `Duplicate` for a sequence that this binding never wrote as the earlier binding's: it pins the sequence after the stream's and appends the row again. This applies to frontier streams only. Other outputs still drop the earlier binding's sequences, as `projections/checkpoints` describes.
