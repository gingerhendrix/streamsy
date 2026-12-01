---
packages:
  "group:streamsy": minor
---

## Stream methods fail with `InvalidStreamParams` instead of throwing

**Breaking change:** A stream method no longer throws when a param value cannot form a stream id, for example a value that contains `/` or is empty. Every method of a stream service (`create`, `append`, `read`, `fold`, `collect`, `decide`, `follow`, `readNext`, `head`, `remove` and `fork`) now binds its params inside the Effect or Stream that it returns, and fails with the new `InvalidStreamParams` error from `@streamsy/core`. Its fields are `stream` (the route template), `parameter` and `message`. Before, `notes.append({ id: "a/b" }, items)` threw a `RangeError` at the call, before any Effect existed, so no `catchTag` could recover it. `followFrontier` and `awaitFrontier` gain the same error.

**Breaking change:** `DurableState.changes` no longer throws on a `null`, `undefined` or empty key. The change keeps an empty key, and the State codec rejects it when the change is encoded, so `append` fails with `EncodeFault`.

Stream classes and projection declarations gain `resolve(params)`. It returns the same value as `at(params)` in an Effect that fails with `InvalidStreamParams`, and never throws. `at` keeps its `RangeError` throw for params that your code chooses. The `cause` of that `RangeError` is now the `InvalidStreamParams`. A routed projection output whose route value cannot form an id fails with a `ProjectionFault` whose `reason` is the `InvalidStreamParams`.

| Before                                                              | After                                                               |
| ------------------------------------------------------------------- | ------------------------------------------------------------------- |
| `notes.append({ id: "a/b" }, items)` throws a `RangeError`          | Fails with `InvalidStreamParams`                                    |
| `Effect.catchTags({ ... })` exhaustive over `AppendFailure<O>`      | Add `InvalidStreamParams`                                           |
| A declared error union for a stream call, such as `ReadFailure`     | Add `InvalidStreamParams` to the union                              |
| `Notes.at(paramsFromRequest)` inside a handler                      | `Notes.resolve(paramsFromRequest)`, then `Effect.flatMap`           |
| `projection.at(paramsFromRequest)`                                  | `projection.resolve(paramsFromRequest)`                             |
| `DurableState.changes(...)` throws `TypeError` on an empty key      | `append` fails with `EncodeFault`                                   |
| `fault.cause instanceof RangeError` for a routed output route value | `Effect.catchReason("ProjectionFault", "InvalidStreamParams", ...)` |

```ts
import { Effect } from "effect";

// Before: throws at the call when the workspace id contains "/"
const write = notes.append({ workspaceId }, items);

// After: a typed failure that the request handler maps to a 404 or 400
const write = notes
  .append({ workspaceId }, items)
  .pipe(Effect.catchTag("InvalidStreamParams", () => Effect.fail(new WorkspaceNotFound())));
```

See [`InvalidStreamParams`](https://streamsy.dev/docs/reference/core/faults#invalidstreamparams) and [`Streamsy.Class`](https://streamsy.dev/docs/reference/core/streamsy#streamsyclass).
