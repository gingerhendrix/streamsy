---
subject: Projection faults
packages:
  "group:streamsy": minor
---

## Narrow `ProjectionFault` by a tagged `reason`

**Breaking change:** `ProjectionFault.reason` is now a tagged error class instead of a string. Catch any projection fault with `Effect.catchTag("ProjectionFault", ...)`, and narrow one or more reasons with `Effect.catchReason("ProjectionFault", "TokenConflict", ...)` or `Effect.catchReasons`.

`ProjectionFault` keeps `phase` and `input`, derives `message` from `reason.message` and sets `cause` to `reason`. Construct one with `new ProjectionFault({ phase, reason: new TokenConflict({ message }) })`.

`@streamsy/projection` exports every reason class along with `ProjectionFaultReason` and `ProjectionFaultReasonTag`. Core errors are used directly when they already describe the cause: `StorageFault`, `TransportFault`, `StreamBusy`, `DecodeFault`, `EncodeFault` and `InvalidStreamParams`.

**Breaking change:** Missing input streams now fail with `InputNotFound` instead of `history-unavailable`. `InputNotFound` carries the stream id in `stream` and the message `"Input stream <id> does not exist. Create it before the first run."`. This covers `Projection.run`, `Projection.tails`, `StateTable` `sync` and `View.live` whenever the store answers `StreamNotFound` (never created or removed).

`HistoryUnavailable` now means a soft-deleted stream (`StreamGone`) or missing history after the checkpoint offset. Both `InputNotFound` and `HistoryUnavailable` are non-retryable, and runners handle them the same way: a binding with a checkpoint still runs its final `gone` unit, and startup replay skips it.

**Breaking change:** SQL failures now surface as a `StorageFault` reason that preserves the SQL error's `isRetryable` flag, instead of retrying every SQL error forever. Unique violations are non-retryable, except when two hosts race the first unit of a Views circuit: the slower host receives a retryable `TokenConflict` in phase `checkpoint` with the SQL error as `cause` and retries.

**Breaking change:** An invalid `limit` or `repairIntervalMs`, an invalid `StateTable` list `limit`, an undeclared output or a handler output value that is not an array now dies as a defect with a `RangeError` naming the option or output, where it previously failed with `invalid-options` or `invalid-output`.

**Breaking change:** `RunnerFailure.reason` and the stored failure reason of a binding hold the reason's tag, such as `"TokenConflict"`. A binding stopped by a `NonRetryable` handler error stores `"NonRetryableHandler"`. Legacy reasons stored by older releases, such as `"token-conflict"`, read as `None`.

SQL storage now fails a read of a corrupt persisted message row with a non-retryable `StorageFault` (`isRetryable: false`) where it previously died.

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
import { Streams } from "@streamsy/core/protocol";
import { Projection } from "@streamsy/projection";

// Create a missing input stream on InputNotFound
const progress =
  yield *
  Projection.run(bound).pipe(
    Effect.catchReason("ProjectionFault", "InputNotFound", () =>
      Streams.create(input).pipe(Effect.andThen(Projection.run(bound))),
    ),
  );

// Before
const ranBefore = Projection.run(bound).pipe(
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

## `Projection.wakeAt` fails the unit with `InvalidWakeTime` instead of throwing

**Breaking change:** `Projection.wakeAt(time)` no longer throws a `RangeError` for a time that is negative, fractional, not a safe integer, `NaN` or infinite. It returns the request with that time, and the pass fails before `Commit` writes anything with a `ProjectionFault` in phase `process` whose `reason` is `InvalidWakeTime`. This applies across `Commit.atLeastOnce`, `Commit.transaction` and frontier streams.

`InvalidWakeTime` is exported from `@streamsy/projection`. Its `wakeAt` field holds the bad value, and its message is `"wakeAt must be a non-negative safe integer in epoch milliseconds, got <time>"`. It is non-retryable, so an attached runner stops the binding and stores `"InvalidWakeTime"`.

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

See [Timers](https://streamsy.dev/docs/projections/process#timers) and [`ProjectionFault` reasons](https://streamsy.dev/docs/reference/projection/faults#reasons).
