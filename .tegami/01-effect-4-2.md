---
subject: Effect 4.2
packages:
  "group:streamsy": minor
---

## Require Effect 4.2.0 and import Effect UI from `effect/ui`

**Breaking change:** Streamsy now requires `effect` and any `@effect/*` peer dependencies at `^4.2.0`. Upgrade the Effect packages together.

**Breaking change:** `@streamsy/sync/effect-ui` and `@streamsy/sync/effect-ui/testing` now import Effect UI from `effect/ui`, which ships in `effect` 4.2. `@streamsy/sync` no longer has an optional `@effect/ui` peer.

Remove any `pkg.pr.new` `@effect/ui` snapshot from your project. Change your `@effect/ui`, `@effect/ui/html`, `@effect/ui/testing` and `@effect/ui/html/testing` imports to `effect/ui`, `effect/ui/html`, `effect/ui/testing` and `effect/ui/html/testing`. See [Effect UI](https://streamsy.dev/docs/sync/effect-ui).
