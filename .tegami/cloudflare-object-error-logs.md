---
packages:
  "@streamsy/cloudflare": patch
---

## Durable Object startup failures and route defects are logged

A `StreamsyObject` answered a failed startup with a 503 and a route defect with a 500, and logged nothing. A stream provided both by the object's `layer` and by a link, for example, gave silent 503s. Both cases now write an `ERROR` log with the cause before the same response. The startup log names the conflicting stream. The 500 body stays `Internal server error` and does not include the defect. `objectHandlers` from `@streamsy/alchemy` shares the startup path and logs its failures the same way. No code changes are needed.
