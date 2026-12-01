---
packages:
  "group:streamsy": minor
---

## Read the retry flag as `isRetryable`

**Breaking change:** The retry flag of every Streamsy error is now `isRetryable`, the name that `SqlError` and `AiError` in `effect` use. `retryable` is removed, with no alias. This covers the `StorageFault` and `PostgresFault` schema fields, the `TransportFault` and `ProjectionFault` getters, `RunnerFailure`, and the failure in the Postgres CDC run status. A store or test that builds a `StorageFault` or `PostgresFault` passes `isRetryable`. The encoded form of `StorageFault` and `PostgresFault` changes with the field.

`isRetryableFault` from `@streamsy/core` now returns `true` for any error whose boolean `isRetryable` is `true`, such as a `ProjectionFault` or your own error, not only for a `StorageFault` or `TransportFault`. It returns a `boolean` and is no longer a type guard for `StreamsFault`.

The `retryable` option of the Cloudflare wakeup host keeps its name, because it is a predicate on a cause, not a property of an error.

| Before                                                                                    | After                                                    |
| ----------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| `new StorageFault({ operation, message, retryable })`                                     | `new StorageFault({ operation, message, isRetryable })`  |
| `new PostgresFault({ operation, message, retryable })`                                    | `new PostgresFault({ operation, message, isRetryable })` |
| `fault.retryable` on `StorageFault`, `TransportFault`, `ProjectionFault`, `PostgresFault` | `fault.isRetryable`                                      |
| `failure.retryable` on `RunnerFailure` and the CDC status                                 | `failure.isRetryable`                                    |
| `isRetryableFault(error)` narrows to `StreamsFault`                                       | `isRetryableFault(error)` returns a `boolean`            |

```ts
import { StorageFault } from "@streamsy/core";

// Before
const fault = new StorageFault({ operation: "read", message: "busy", retryable: true });
const again = fault.retryable;

// After
const fault = new StorageFault({ operation: "read", message: "busy", isRetryable: true });
const again = fault.isRetryable;
```

See [Faults](https://streamsy.dev/docs/reference/core/faults) and [`ProjectionFault`](https://streamsy.dev/docs/reference/projection/faults#projectionfault).
