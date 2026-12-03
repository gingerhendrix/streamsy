---
packages:
  "group:streamsy": minor
---

## Rename four projection names that collided with other meanings

**Breaking change:** Four names in `@streamsy/projection` change, with no aliases.

- `unit.key` is now `unit.idempotencyKey`. It is the same value, stable across retries of one unit. The new name keeps it apart from `Projection.key(bound)`, which returns the projection's identity.
- The `PassResult` status `"progress"` is now `"committed"`. A pass returns it when it committed one unit. `"caught-up"` and `"source-closed"` do not change.
- The declaration field `retry` is now `bindingRetry`, on the five constructors and `View.circuit`. Its `schedule`, `maxAttempts` and `onExhausted` do not change. A declaration that still has a `retry` property throws `RangeError("Projection <id>: retry was renamed to bindingRetry.")`. The `retry` options of `Projection.follow`, `Projection.decide` and `View.live`, and the `ProjectionRetry` reference, keep their names.
- The `ProjectionFault` phase `"process"` is now `"handler"`. The other phases, `"load"`, `"read"`, `"pin"` and `"checkpoint"`, do not change. The `process` constructor, its `process` field and the `process` method of a bound projection keep their names.

Stored records do not change.

| Before                                                   | After                                                           |
| -------------------------------------------------------- | --------------------------------------------------------------- |
| `unit.key`                                               | `unit.idempotencyKey`                                           |
| `result.status === "progress"`                           | `result.status === "committed"`                                 |
| `Projection.process({ ..., retry: { maxAttempts: 3 } })` | `Projection.process({ ..., bindingRetry: { maxAttempts: 3 } })` |
| `fault.phase === "process"`                              | `fault.phase === "handler"`                                     |
| `new ProjectionFault({ phase: "process", reason })`      | `new ProjectionFault({ phase: "handler", reason })`             |

```ts
// Before
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  retry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.key)),
});

// After
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  bindingRetry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.idempotencyKey)),
});
```
