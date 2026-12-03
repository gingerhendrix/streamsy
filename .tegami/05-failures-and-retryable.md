---
subject: Retry flags and stream parameter failures
packages:
  "group:streamsy": minor
---

## Read the retry flag as `isRetryable`

**Breaking change:** Every Streamsy error now names its retry flag `isRetryable`, matching `SqlError` and `AiError` in `effect`. `retryable` is removed with no alias across `StorageFault` and `PostgresFault` schema fields, `TransportFault` and `ProjectionFault` getters, `RunnerFailure` and Postgres CDC run status failures. Construction and encoded forms of `StorageFault` and `PostgresFault` use `isRetryable`.

**Breaking change:** `isRetryableFault` from `@streamsy/core` now returns `true` for any error whose boolean `isRetryable` property is `true`, including `ProjectionFault` and custom errors, not only `StorageFault` and `TransportFault`. It returns `boolean` and is no longer a type guard narrowing to `StreamsFault`.

The `retryable` option of the Cloudflare wakeup host keeps its name because it is a predicate on a cause, not an error property.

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

## Stream methods fail with `InvalidStreamParams` instead of throwing

**Breaking change:** Parameterized stream operations no longer throw `RangeError` when a param value cannot form a stream id, such as an empty string or a value containing `/`. `service.at(params)` never throws.

Every method on the returned handle (`create`, `append`, `read`, `fold`, `collect`, `decide`, `follow`, `readNext`, `head`, `remove` and `fork`) and its `address` effect bind params inside the Effect or Stream and fail with `InvalidStreamParams` from `@streamsy/core`.

`InvalidStreamParams` carries `stream` (the route template), `parameter` and `message`. `followFrontier` and `awaitFrontier` gain the same error when given a parameterized handle.

**Breaking change:** `DurableState.changes` no longer throws `TypeError` on a `null`, `undefined` or empty key. The change keeps an empty key and the State codec rejects it during encoding, so `append` fails with `EncodeFault`.

Stream classes and projection declarations with params gain `resolve(params)`, returning the same value as `at(params)` inside an Effect that fails with `InvalidStreamParams` and never throws.

Calling `at(params)` on a class or projection declaration still throws `RangeError` for code-chosen params, with `InvalidStreamParams` as its `cause`. A routed projection output whose route value cannot form an id fails with a `ProjectionFault` whose `reason` is `InvalidStreamParams`.

| Before                                                              | After                                                                                                                                       |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `notes.append({ id: "a/b" }, items)` throws a `RangeError`          | `notes.at({ id: "a/b" }).append(items)` fails with `InvalidStreamParams`                                                                    |
| `Effect.catchTags({ ... })` exhaustive over `AppendFailure<O>`      | Add `InvalidStreamParams` for a handle from `at(params)`                                                                                    |
| A declared error union for a parameterized call, like `ReadFailure` | Add `InvalidStreamParams` to the union                                                                                                      |
| `Notes.at(paramsFromRequest)` inside a handler                      | `(yield* Notes).at(paramsFromRequest)` whose methods fail with `InvalidStreamParams`, or `Notes.resolve(paramsFromRequest)` for the address |
| `projection.at(paramsFromRequest)`                                  | `projection.resolve(paramsFromRequest)`                                                                                                     |
| `DurableState.changes(...)` throws `TypeError` on an empty key      | `append` fails with `EncodeFault`                                                                                                           |
| `fault.cause instanceof RangeError` for a routed output route value | `Effect.catchReason("ProjectionFault", "InvalidStreamParams", ...)`                                                                         |

```ts
import { Effect } from "effect";

// Before: throws at the call when the workspace id contains "/"
const write = notes.append({ workspaceId }, items);

// After: a typed failure that the request handler maps to a 404 or 400
const write = notes
  .at({ workspaceId })
  .append(items)
  .pipe(Effect.catchTag("InvalidStreamParams", () => Effect.fail(new WorkspaceNotFound())));
```

See [`InvalidStreamParams`](https://streamsy.dev/docs/reference/core/faults#invalidstreamparams) and [`Streamsy.Class`](https://streamsy.dev/docs/reference/core/streamsy#streamsyclass).
