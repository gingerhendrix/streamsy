---
packages:
  "@streamsy/projection": patch
---

## A fixed empty tail stays caught up after a later append

`Projection.lag` and `Projection.caughtUp` measure a binding that has not read an input yet with one read from the start. Any message in that read counted, so a vector from `Projection.tails` that captured an empty stream stopped being caught up as soon as a producer appended after the capture. The measurement now counts only messages at or before the captured tail when the read carries message offsets, as local storage reads do. A read without message offsets, such as one over a remote HTTP transport, still counts any message.
