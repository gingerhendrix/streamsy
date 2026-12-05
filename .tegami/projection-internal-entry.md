---
packages:
  "group:streamsy": minor
---

## The frontier helpers leave the `@streamsy/projection` root

**Breaking change:** `isFrontierCollection`, `unitFrontiers` and `validateFrontier` are no longer exported from the root of `@streamsy/projection`. They were never documented. `@streamsy/views` uses them, so they move to a new `@streamsy/projection/internal` entry, which is not public API and can change in any release.

```ts
// 0.18.0
import { isFrontierCollection } from "@streamsy/projection";

// Now: no public replacement. The internal entry can change in any release.
import { isFrontierCollection } from "@streamsy/projection/internal";
```

To publish frontier rows from a projection, use the `frontier` option or `Projection.frontier`. See [Publish a frontier](https://streamsy.dev/docs/projections/frontier).
