---
packages:
  "@streamsy/projection": patch
---

## A `process` with a frontier stream retries a unit with the same items, `due` and key

Without `transaction: true`, `Projection.process` with `frontier: X` ran its handler before it saved the input range. If the handler failed after an external effect, the retry read the input again. When more items had arrived, it got a longer range and a different `unit.idempotencyKey`, so a destination that deduplicates by that key could accept the effect twice. The binding now saves the range and its frontier stream producer position before the handler runs, as a plain `process` does. A retry gets the same items and the same key.

The pin of a binding that writes output batches without `transaction: true`, such as `process` with a frontier stream, also dropped `unit.due`. When a due wake and new input shared a unit and the final save failed, the retry got `due: None` and a key without the wake time. The pin now keeps `due`, as the plain `process` pin does.

See [Delivery guarantees](https://streamsy.dev/docs/projections/guarantees).
