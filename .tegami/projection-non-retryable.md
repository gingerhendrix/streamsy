---
packages:
  "group:streamsy": minor
---

## Stop a binding on any failure whose `isRetryable` is `false`

**Breaking change:** An attached runner now stops a binding when its handler fails with any error whose `isRetryable` is the boolean `false`, as core's `isRetryableFault` reads it. Before, only a `ProjectionFault`, a `StorageFault` or an error that carried the `NonRetryable` marker stopped it. Any other error retried with backoff and no attempt limit.

A handler error that already has `isRetryable: false` therefore stops its binding on the first failure, where it retried in 0.17. To keep retrying it, remove the field or make it `true`. A stopped binding resumes after `registry.retry` or a restart, as before.

The `NonRetryable` marker stays exported and still stops a binding. A binding stopped by the marker or by the flag stores the reason `NonRetryableHandler` and is not counted as exhausted, so `onExhausted` does not run. A non-retryable `ProjectionFault` keeps its own reason tag.

| Before                                                          | After                                                          |
| --------------------------------------------------------------- | -------------------------------------------------------------- |
| A handler error with `isRetryable: false` retries without limit | It stops the binding, with stored reason `NonRetryableHandler` |
| A handler error with `[NonRetryable]: true` stops the binding   | No change                                                      |

```ts
import { Schema } from "effect";

class Rejected extends Schema.TaggedError<Rejected>()("Rejected", {
  message: Schema.String,
}) {
  // Stops the binding under Projection.attach. No NonRetryable marker is needed.
  readonly isRetryable = false;
}
```
