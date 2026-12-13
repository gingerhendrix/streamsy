---
packages:
  "@streamsy/projection": patch
---

## `Projection.current` gives a fold the same first unit as `Projection.run`

In a binding's first unit, an empty input that moved off `"-1"` to its stream's start offset contributes no range in `Projection.run`. `Projection.current` gave the fold a range for it, so a fold that read `unit.ranges` or `unit.idempotencyKey` returned a different state from `run` at the same offsets. `current` now selects ranges and advances offsets with the code that `run` uses, and still reports the empty input's real start offset.
