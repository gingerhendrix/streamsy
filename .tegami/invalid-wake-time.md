---
packages:
  "group:streamsy": minor
---

## `Projection.wakeAt` fails the unit with `InvalidWakeTime` instead of throwing

**Breaking change:** `Projection.wakeAt(time)` no longer throws a `RangeError` for a time that is negative, fractional, not a safe integer, `NaN` or infinite. It returns the request with that time, and the pass fails with a `ProjectionFault` in phase `process` whose `reason` is the new `InvalidWakeTime`, before the Commit writes anything. This holds for `Commit.atLeastOnce`, `Commit.transaction` and a frontier stream alike. Before, the throw happened inside the handler, where a time computed from input data could not be recovered with `catchTag`.

`InvalidWakeTime` is exported from `@streamsy/projection`. Its `wakeAt` field holds the time that the handler returned, and its message is "wakeAt must be a non-negative safe integer in epoch milliseconds, got <time>". It is not retryable: the same input gives the same time again. An attached runner stops the binding and stores the reason `InvalidWakeTime`.

| Before                                                    | After                                                           |
| --------------------------------------------------------- | --------------------------------------------------------------- |
| `expect(() => Projection.wakeAt(-1)).toThrow(RangeError)` | `Projection.wakeAt(-1).wakeAt === -1`                           |
| A handler that returns `wakeAt(NaN)` dies with a defect   | The pass fails with `ProjectionFault`, reason `InvalidWakeTime` |
| Exhaustive `Effect.catchReasons("ProjectionFault", ...)`  | Add `InvalidWakeTime`, or let the fault stop the binding        |

```ts
import { Effect } from "effect";
import { Projection } from "@streamsy/projection";

const ran = Projection.run(reminders).pipe(
  Effect.catchReason("ProjectionFault", "InvalidWakeTime", (reason) =>
    Effect.logError(`bad reminder time ${reason.wakeAt}`),
  ),
);
```

See [Timers](https://streamsy.dev/docs/projections/process#timers) and [`ProjectionFault`](https://streamsy.dev/docs/reference/projection/faults#reasons).
