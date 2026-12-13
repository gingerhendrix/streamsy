---
packages:
  "@streamsy/projection": patch
---

## A `process` with a frontier stream pins its unit before the handler runs

Without `transaction: true`, `Projection.process` with `frontier: X` ran its handler before it saved the input range. If the handler failed after an external effect, the retry read the input again. When more items had arrived, it got a longer range and a different `unit.idempotencyKey`, so a destination that deduplicates by that key could accept the effect twice. The binding now saves the range and its frontier stream producer position before the handler runs, as a plain `process` does. A retry gets the same items and the same key.

See [Delivery guarantees](https://streamsy.dev/docs/projections/guarantees).
