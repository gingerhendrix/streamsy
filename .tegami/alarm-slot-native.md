---
subject: AlarmSlot.native and Wakeups.make
packages:
  "group:streamsy": minor
---

## Export the alarm scheduler from `@streamsy/cloudflare`

**Breaking change:** `alarmSlotLayer(storage)` is removed. Use `AlarmSlot.native(storage)`. There is no alias. `AlarmSlot` is exported from the `@streamsy/cloudflare` root, `@streamsy/cloudflare/portable` and `@streamsy/cloudflare/host`. In an Alchemy object, delete the call or move it to the new `alarm` option: see "Alchemy objects share their alarm with Alchemy callbacks".

`AlarmSlot.native` takes an `AlarmStorage`, a structural type with `getAlarm`, `setAlarm` and `deleteAlarm`. `state.storage` satisfies it, and the signature names no `@cloudflare/workers-types` type.

`Wakeups.make(wakeups)` is new. It runs the given wakeups over the `AlarmSlot` in context and returns `{ alarm, wakeups }`, so a hand-written Durable Object class can run app wakeups without `StreamsyObject`. It adds no built-in wakeup. `StreamsyObject.make` and `objectHandlers` still add `streamsy/expiry` themselves. The `streamsy/` wakeup name prefix is reserved for Streamsy.

In an object that runs wakeups, the scheduler is the only writer of the alarm. Raw `setAlarm` and `deleteAlarm` are not supported there. Put deadline work into a `Wakeup`, and keep jobs with a payload in a table that one wakeup drives. See [Schedule work with alarms](https://streamsy.dev/docs/servers/cloudflare/alarms).

| Before                                                        | After                                                                                                              |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `import { alarmSlotLayer } from "@streamsy/serve/cloudflare"` | `import { AlarmSlot } from "@streamsy/cloudflare"`, or `/portable` in an Alchemy stack                             |
| No scheduler for a hand-written Durable Object class          | `Wakeups.make([...]).pipe(Effect.provide(AlarmSlot.native(ctx.storage)))`, then `alarm` from the class's `alarm()` |
