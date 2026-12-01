---
packages:
  "group:streamsy": minor
---

## Stream methods fail with `InvalidStreamParams` instead of throwing

**Breaking change:** A stream operation no longer throws when a param value cannot form a stream id, for example a value that contains `/` or is empty. `service.at(params)` never throws, and every method of the handle that it returns (`create`, `append`, `read`, `fold`, `collect`, `decide`, `follow`, `readNext`, `head`, `remove` and `fork`) binds the params inside the Effect or Stream that it returns, and fails with the new `InvalidStreamParams` error from `@streamsy/core`. Its fields are `stream` (the route template), `parameter` and `message`. Before, `notes.append({ id: "a/b" }, items)` threw a `RangeError` at the call, before any Effect existed, so no `catchTag` could recover it. `followFrontier` and `awaitFrontier` gain the same error.

**Breaking change:** `DurableState.changes` no longer throws on a `null`, `undefined` or empty key. The change keeps an empty key, and the State codec rejects it when the change is encoded, so `append` fails with `EncodeFault`.

Stream classes and projection declarations with params gain `resolve(params)`. It returns the same value as `at(params)` in an Effect that fails with `InvalidStreamParams`, and never throws. The class `at` keeps its `RangeError` throw for params that your code chooses. The `cause` of that `RangeError` is now the `InvalidStreamParams`. A routed projection output whose route value cannot form an id fails with a `ProjectionFault` whose `reason` is the `InvalidStreamParams`.

| Before                                                              | After                                                                                                                                        |
| ------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `notes.append({ id: "a/b" }, items)` throws a `RangeError`          | `notes.at({ id: "a/b" }).append(items)` fails with `InvalidStreamParams`                                                                     |
| `Effect.catchTags({ ... })` exhaustive over `AppendFailure<O>`      | Add `InvalidStreamParams`                                                                                                                    |
| A declared error union for a stream call, such as `ReadFailure`     | Add `InvalidStreamParams` to the union                                                                                                       |
| `Notes.at(paramsFromRequest)` inside a handler                      | `(yield* Notes).at(paramsFromRequest)`, whose methods fail with `InvalidStreamParams`, or `Notes.resolve(paramsFromRequest)` for the address |
| `projection.at(paramsFromRequest)`                                  | `projection.resolve(paramsFromRequest)`                                                                                                      |
| `DurableState.changes(...)` throws `TypeError` on an empty key      | `append` fails with `EncodeFault`                                                                                                            |
| `fault.cause instanceof RangeError` for a routed output route value | `Effect.catchReason("ProjectionFault", "InvalidStreamParams", ...)`                                                                          |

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
