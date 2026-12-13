---
packages:
  "@streamsy/projection": patch
---

## A frontier stream keeps moving after `Projection.forget`

`Projection.forget` deletes a binding's checkpoint and leaves its output streams in place. The next run started again at producer sequence 0 under the same producer id and epoch, and a rebuild usually takes fewer units than the first run. A frontier stream that already held the earlier run's sequences answered `Duplicate` until the new sequence passed them, so the rebuild and the units after it wrote no frontier row and `Frontier.await` on a new append never resolved. This applied to the `frontier` option without `transaction: true` and to `Projection.frontier`. The producer path now treats a `Duplicate` for a sequence that this binding never wrote as the earlier run's: it pins the sequence after the stream's last one and appends the row again. This applies to frontier streams only. Other outputs still drop the earlier run's sequences, as `projections/checkpoints` describes.
