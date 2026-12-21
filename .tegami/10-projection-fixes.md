---
subject: Projection runner and StateTable fixes
packages:
  "@streamsy/projection": patch
---

## Retries, pinning, and frontier outputs

- **Jittered default binding retry:** Without `bindingRetry.schedule`, failed bindings backed off at exact 1 s, 2 s, 4 s intervals up to 1 hour, causing simultaneous retries. The default schedule now jitters each delay by up to 20% either way (capped at 1 hour, unlimited attempts), matching the pass retry schedule.
- **`Projection.process` with a frontier stream pins before running:** Without `transaction: true`, a `Projection.process` binding with `frontier` ran its handler before saving the input range. If more items arrived before a retry, the retry received a wider range and a different `unit.idempotencyKey`. The runner now pins the range and frontier producer position before running the handler. Producer-path pins also preserve `unit.due` across retries, so retries see the same items, `due`, and `idempotencyKey`. See [Delivery guarantees](https://streamsy.dev/docs/projections/guarantees).
- **Quiet inputs stay identical on pinned retry:** When a pinned unit retried after a failure, an input with no new items was rebuilt with `upToDate: false` even though the first attempt saw `upToDate: true`. On a first unit, its `from` also shifted to the stream's start offset instead of `"-1"`. The pin now preserves `from`, `nextOffset`, and `upToDate` for quiet inputs so retries see the exact same slice. Pins saved by earlier versions still load and retry as before.

## Reads, catch-up, triggers, and `StateTable`

- **`Projection.current` matches `Projection.run` on the first unit:** On a binding's first unit, `Projection.current` included a range for an empty input moving off `"-1"`. Folds reading `unit.ranges` or `unit.idempotencyKey` therefore differed from `Projection.run`. `current` now omits ranges for empty first-unit inputs while still reporting their start offsets.
- **Fixed empty tails stay caught up:** `Projection.lag` and `Projection.caughtUp` previously treated any later append as unread against a `Projection.tails` vector captured while the stream was empty. Local storage reads (which carry message offsets) now count only messages at or before the captured tail. Remote HTTP reads without per-message offsets still count any message.
- **Input names matching `Object.prototype` keys:** Inputs named like `constructor`, `toString`, or `hasOwnProperty` missed their final close unit, kept `Projection.lag` from reporting caught up, and failed pinned retries with `InvalidRecord`. Checkpoint lookups now read own keys only.
- **Remote trigger follower avoids redundant reads:** After each commit, a remote trigger follower re-read from the offset it had just read past. Under `live: "websocket"`, that dropped and reopened the socket. It now advances from the offset returned by the previous page.
- **`StateTable` ignores fiber `SafeIntegers`:** On `BunStorage`, running with `SqlClient.SafeIntegers` set to `true` caused `StateTable` SQL reads to return `bigint` values. Snapshot starts then failed with a `BigInt` addition `TypeError`. `StateTable` now reads its own SQL integers as numbers while leaving handler SQL queries with the application's setting.
