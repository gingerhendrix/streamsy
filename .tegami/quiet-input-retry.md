---
packages:
  "@streamsy/projection": patch
---

## A retried unit shows a quiet input as the first attempt saw it

When a unit was pinned and its first attempt failed, the retry rebuilt an input that had no new items as an empty slice with `upToDate: false`, and in a first unit with `from` at the stream's start offset instead of `"-1"`. The first attempt had seen `upToDate: true`. A handler that branched on the flag, such as a `mapAccumBatch` waiting for both inputs, could then settle state that disagreed with the output it had already appended under the same `idempotencyKey`. The pin now keeps the `from`, `nextOffset` and `upToDate` of each input without a range, and a retry shows the same slice without reading new data. The unit key is unchanged. A pin written by an earlier version still loads and retries as before.
