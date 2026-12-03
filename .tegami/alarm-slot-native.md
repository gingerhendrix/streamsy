---
subject: AlarmSlot.native and Wakeups.make
packages:
  "group:streamsy": minor
---

## Export the alarm scheduler from `@streamsy/cloudflare`

**Breaking change:** `alarmSlotLayer(storage)` is removed. Use `AlarmSlot.native(storage)`. There is no alias. `AlarmSlot` is now exported from the `@streamsy/cloudflare` root, and `@streamsy/cloudflare/host` still exports it.

`AlarmSlot.native` takes an `AlarmStorage`, a structural type with `getAlarm`, `setAlarm` and `deleteAlarm`. `state.storage` satisfies it, and the signature names no `@cloudflare/workers-types` type.

`Wakeups.make(wakeups)` is new. It runs the given wakeups over the `AlarmSlot` in context and returns `{ alarm, wakeups }`, so a hand-written Durable Object class can run app wakeups without `StreamsyObject`. It adds no built-in wakeup. `StreamsyObject.make` and `objectHandlers` still add `streamsy/expiry` themselves. The `streamsy/` wakeup name prefix is reserved for Streamsy.

| Before                                                  | After                                                                                                              |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `import { alarmSlotLayer } from "@streamsy/cloudflare"` | `import { AlarmSlot } from "@streamsy/cloudflare"`                                                                 |
| `alarmSlotLayer(state.raw.storage)`                     | `AlarmSlot.native(state.raw.storage)`                                                                              |
| `import { AlarmSlot } from "@streamsy/cloudflare/host"` | Unchanged, or from `@streamsy/cloudflare`                                                                          |
| No scheduler for a hand-written Durable Object class    | `Wakeups.make([...]).pipe(Effect.provide(AlarmSlot.native(ctx.storage)))`, then `alarm` from the class's `alarm()` |
