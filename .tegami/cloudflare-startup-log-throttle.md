---
packages:
  "@streamsy/cloudflare": patch
---

## A repeated Durable Object startup failure is logged once a minute

A failed `StreamsyObject` startup is not cached, so every request and alarm retries it. A persistent fault, such as a stream provided both by the object's `layer` and by a link, wrote one `ERROR` log for each attempt. The log is now written at most once a minute for each distinct cause. A log written after skipped attempts carries their count in the `repeats` annotation. A different cause logs at once. Attempts and responses do not change: each failed request still gets a 503 and retries the startup. `objectHandlers` from `@streamsy/alchemy` shares the startup path. No code changes are needed.
