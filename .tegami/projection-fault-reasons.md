---
packages:
  "group:streamsy": minor
---

## Narrow projection faults by a tagged `reason`

**Breaking change:** `ProjectionFault.reason` is now a tagged error class, not a string. Catch every projection fault with `Effect.catchTag("ProjectionFault", ...)` as before, and narrow one reason with `Effect.catchReason("ProjectionFault", "TokenConflict", ...)` or several with `Effect.catchReasons`. `ProjectionFault` keeps `phase` and `input`. Its `message` is the reason's message, and its `cause` is the reason. Build a fault with `new ProjectionFault({ phase, reason: new TokenConflict({ message }) })`.

`@streamsy/projection` exports the reason classes, the `ProjectionFaultReason` union and the `ProjectionFaultReasonTag` type. Where a core error already says why, it is the reason itself: `StorageFault`, `TransportFault`, `StreamBusy`, `DecodeFault`, `EncodeFault` and `InvalidStreamParams`.

**Breaking change:** A SQL failure is now a `StorageFault` reason that keeps the retry flag of the SQL error. Before, every SQL failure in a projection counted as retryable, so a SQL error that can never succeed was retried for ever. A unique violation is not retryable, with one exception: when two hosts race the first unit of a Views circuit, the slower host gets a retryable `TokenConflict` in phase `checkpoint`, whose `cause` is the SQL error, and retries as it did before.

**Breaking change:** A bad `limit` or `repairIntervalMs`, a bad `StateTable` list `limit`, an undeclared output and a handler output value that is not an array are defects. The effect dies with a `RangeError` that names the option or output, where it failed with reason `invalid-options` or `invalid-output` before.

**Breaking change:** `RunnerFailure.reason` and the stored failure reason of a binding hold the reason's tag, such as `TokenConflict`. A binding that a `NonRetryable` handler error stopped stores `NonRetryableHandler`. A reason that an older release stored, such as `token-conflict`, reads as `None`.

An input stream that does not exist has its own reason, `InputNotFound`, with the stream id in `stream` and the message "Input stream <id> does not exist. Create it before the first run." Before, a run, `Projection.tails`, `StateTable` `sync` and `View.live` gave reason `history-unavailable` for it. `HistoryUnavailable` now means a deleted input, or missing history after the checkpoint offset. Both are non-retryable. A store answers `StreamNotFound` for a stream that was never created and for one that was removed, so `InputNotFound` covers both, while a soft-deleted stream (`StreamGone`) stays `HistoryUnavailable`. Runners handle the two reasons alike: a binding with a checkpoint still runs its final `gone` unit, and startup replay still skips the binding.

```ts
const progress =
  yield *
  Projection.run(bound).pipe(
    Effect.catchReason("ProjectionFault", "InputNotFound", () =>
      Streams.create(input).pipe(Effect.andThen(Projection.run(bound))),
    ),
  );
```

SQL storage now fails a read of a corrupt persisted message row with a `StorageFault` whose `isRetryable` is `false`, where it died before.

| Before                                                              | After                                                                    |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `fault.reason === "token-conflict"`                                 | `Predicate.isTagged(fault.reason, "TokenConflict")`                      |
| `catchIf((f) => f.reason === "retired-generation", ...)`            | `catchReason("ProjectionFault", "RetiredGeneration", ...)`               |
| `new ProjectionFault({ phase, reason: "token-conflict", message })` | `new ProjectionFault({ phase, reason: new TokenConflict({ message }) })` |
| `reason: "storage-failure"` with a `StorageFault` in `cause`        | `reason` is the `StorageFault` or `TransportFault`                       |
| `reason: "output-busy"`                                             | `StreamBusy`                                                             |
| `history-unavailable`, `identity-mismatch`, `invalid-record`        | `HistoryUnavailable`, `IdentityMismatch`, `InvalidRecord`                |
| `history-unavailable` for an input stream that does not exist       | `InputNotFound`                                                          |
| `range-unreproducible`, `retired-generation`                        | `RangeUnreproducible`, `RetiredGeneration`                               |
| `stale-epoch`                                                       | `SupersededGeneration`                                                   |
| `unsupported-composition`                                           | `UnsupportedComposition`                                                 |
| `invalid-source`                                                    | `InvalidSource`, or `DecodeFault` for an item that does not decode       |
| `invalid-output`                                                    | `OutputRejected`, `EncodeFault`, `InvalidStreamParams`, or a defect      |
| `identity-mismatch` from `Registry.awaitOffset` on a generation     | `GenerationMismatch`                                                     |
| `invalid-options`                                                   | A defect with a `RangeError`                                             |
| `RunnerFailure.reason`: `Option.some("token-conflict")`             | `Option.some("TokenConflict")`                                           |

```ts
import { Effect } from "effect";
import { Projection } from "@streamsy/projection";

// Before
const ran = Projection.run(bound).pipe(
  Effect.catchIf(
    (fault) => fault.reason === "retired-generation",
    () => Effect.succeed("retired" as const),
  ),
);

// After
const ran = Projection.run(bound).pipe(
  Effect.catchReason("ProjectionFault", "RetiredGeneration", () =>
    Effect.succeed("retired" as const),
  ),
);
```

See [`ProjectionFault`](https://streamsy.dev/docs/reference/projection/faults#projectionfault) and [Faults](https://streamsy.dev/docs/projections/checkpoints#faults).
