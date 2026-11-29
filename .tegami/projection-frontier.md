---
packages:
  "@streamsy/core": minor
  "@streamsy/projection": minor
---

## Publish projection frontiers alongside State rows

Add `Streamsy.frontier` to a State output's collections and set `frontier: true` on `Projection.emit`, `Projection.mapAccum`, or `Projection.mapAccumBatch`. The projection appends source offsets after the unit's rows in the same append, even when the unit has no rows of its own. A chain can forward the offsets of earlier inputs to readers of the final output. See [Frontier rows](https://streamsy.dev/docs/projections/outputs#frontier-rows).
