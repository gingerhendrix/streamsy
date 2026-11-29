---
packages:
  "@streamsy/views": minor
---

## Publish frontier rows from Views circuits

Add `Streamsy.frontier` to a fixed State output and set `frontier: true` on `View.circuit`. The circuit appends direct and forwarded source offsets after its derived rows in the same append, including units that only advance source offsets. See [Publish frontier rows](https://streamsy.dev/docs/views/declare-and-run#publish-frontier-rows).
