---
subject: Cloudflare, Alchemy and alarms
packages:
  "group:streamsy": minor
---

## Move the Cloudflare host to `@streamsy/cloudflare` and the Alchemy adapter to `@streamsy/alchemy`

**Breaking change:** `@streamsy/serve/cloudflare` is removed. Its exports move to the new `@streamsy/cloudflare` package. Install `@streamsy/cloudflare` and change the import path. One export is also renamed: `alarmSlotLayer` becomes `AlarmSlot.native`, as described below.

**Breaking change:** `@streamsy/serve/alchemy` is removed. The Alchemy adapter moves to `@streamsy/alchemy/cloudflare` in the new `@streamsy/alchemy` package, which has no root entry. It exports only `router`, `objectFetch`, `objectHandlers` and `ObjectHandlers`. It no longer re-exports `Wakeup`, `Wakeups`, `alarmSlotLayer`, `Placement`, `rule`, `ObjectStreams`, `ObjectLink` or their types. Import those from `@streamsy/cloudflare/portable`, described below, with `alarmSlotLayer` renamed to `AlarmSlot.native`.

`@streamsy/alchemy` names `alchemy` and `@alchemy.run/cloudflare` as required peer dependencies at exactly `2.0.0-beta.87`. `@streamsy/cloudflare` does not name them.

The Effect service keys of the Cloudflare host change from `@streamsy/serve/cloudflare/...` to `@streamsy/cloudflare/...`, for example `@streamsy/cloudflare/AlarmSlot` and `@streamsy/cloudflare/Wakeups`. They exist only in memory, so no stored data changes.

`@streamsy/cloudflare/portable` is a new entry point. It exports everything in the `@streamsy/cloudflare` root except `StreamsyObject` and its types, and it does not load `cloudflare:workers`. Alchemy imports the Worker module in Node when it plans or deploys a stack, and the root fails to load there. In an Alchemy stack, import `Placement`, `rule`, `Wakeup`, `Wakeups`, `AlarmSlot`, `ObjectStreams`, `ObjectLink` and their types from `@streamsy/cloudflare/portable`.

`@streamsy/cloudflare/host` is a new entry point for host authors. It exports the object runtime that `StreamsyObject.make` and the Alchemy adapter share: `acquireObject`, `providedApp`, `unavailable`, `ObjectApp`, `withLinks`, `isReserved`, `resolvePlacement`, `Placement`, `objectTransportError` and `AlarmSlot`. It does not load `cloudflare:workers`.

| Before                                                                 | After                                                                                                        |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `import { StreamsyObject, router } from "@streamsy/serve/cloudflare"`  | `import { StreamsyObject, router } from "@streamsy/cloudflare"`                                              |
| `import * as Host from "@streamsy/serve/alchemy"`                      | `import * as Host from "@streamsy/alchemy/cloudflare"`                                                       |
| `Host.router`, `Host.objectFetch`, `Host.objectHandlers`               | Unchanged, from `@streamsy/alchemy/cloudflare`                                                               |
| `Host.Placement`, `Host.rule`                                          | `Placement`, `rule` from `@streamsy/cloudflare/portable`                                                     |
| `Host.Wakeup`, `Host.Wakeups`, `Host.ObjectStreams`, `Host.ObjectLink` | `Wakeup`, `Wakeups`, `ObjectStreams`, `ObjectLink` from `@streamsy/cloudflare/portable`                      |
| `bun add @streamsy/serve`, for a Cloudflare host                       | `bun add @streamsy/cloudflare`                                                                               |
| `bun add @streamsy/serve alchemy @alchemy.run/cloudflare`, for Alchemy | `bun add @streamsy/alchemy @streamsy/cloudflare alchemy@2.0.0-beta.87 @alchemy.run/cloudflare@2.0.0-beta.87` |

See [Cloudflare reference](https://streamsy.dev/docs/reference/cloudflare) and [Alchemy reference](https://streamsy.dev/docs/reference/alchemy/cloudflare).

## Export the alarm scheduler from `@streamsy/cloudflare`

**Breaking change:** `alarmSlotLayer(storage)` is removed. Use `AlarmSlot.native(storage)`. There is no alias. `AlarmSlot` is exported from the `@streamsy/cloudflare` root, `@streamsy/cloudflare/portable` and `@streamsy/cloudflare/host`. In an Alchemy object, delete the call or move it to the new `alarm` option, as described below.

`AlarmSlot.native` takes an `AlarmStorage`, a structural type with `getAlarm`, `setAlarm` and `deleteAlarm`. `state.storage` satisfies it, and the signature names no `@cloudflare/workers-types` type.

`Wakeups.make(wakeups)` is new. It runs the given wakeups over the `AlarmSlot` in context and returns `{ alarm, wakeups }`, so a hand-written Durable Object class can run app wakeups without `StreamsyObject`. It adds no built-in wakeup. `StreamsyObject.make` and `objectHandlers` still add `streamsy/expiry` themselves. The `streamsy/` wakeup name prefix is reserved for Streamsy.

In an object that runs wakeups, the scheduler is the only writer of the alarm. Raw `setAlarm` and `deleteAlarm` are not supported there. Put deadline work into a `Wakeup`, and keep jobs with a payload in a table that one wakeup drives. See [Schedule work with alarms](https://streamsy.dev/docs/servers/cloudflare/alarms).

| Before                                                        | After                                                                                                              |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `import { alarmSlotLayer } from "@streamsy/serve/cloudflare"` | `import { AlarmSlot } from "@streamsy/cloudflare"`, or `/portable` in an Alchemy stack                             |
| No scheduler for a hand-written Durable Object class          | `Wakeups.make([...]).pipe(Effect.provide(AlarmSlot.native(ctx.storage)))`, then `alarm` from the class's `alarm()` |

## Alchemy objects share their alarm with Alchemy callbacks

**Breaking change:** `objectHandlers` from `@streamsy/alchemy/cloudflare` now books the object's wakeups through one Alchemy callback named `streamsy/wakeups`. `layer` no longer provides `AlarmSlot`. The object can register its own callbacks with `Alchemy.makeCallback` beside it. The object's `alarm` handler runs the wakeup pass, as before. A slot left in `layer` is replaced by the callback slot, so remove it.

The name `streamsy/wakeups` is stored with each pending job. It is fixed from this release on. Do not register an app callback with that name.

To keep Streamsy as the only owner of the native alarm, pass `alarm: AlarmSlot.native(state.raw.storage)`. In that exclusive mode the host registers no callback, and the object must not call `Alchemy.makeCallback` or `scheduleEvent`. An object that moves from exclusive to shared mode keeps its pending wakeups: its next native alarm runs the pass, which books the callback job.

**Breaking change:** `objectHandlers` now also requires Alchemy's `RuntimeContext`. Call it in the object's per-instance Effect, which provides it.

Import `AlarmSlot` from `@streamsy/cloudflare/portable` in an Alchemy stack. See [Alchemy objects](https://streamsy.dev/docs/servers/cloudflare/alarms#alchemy-objects).

| Before                                                                                       | After                                                                                  |
| -------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `layer: Layer.mergeAll(storage, Host.alarmSlotLayer(state.raw.storage))` in `objectHandlers` | `layer: storage`. Shared mode, through the `streamsy/wakeups` callback                 |
| Streamsy as the only owner of the native alarm                                               | `layer: storage, alarm: AlarmSlot.native(state.raw.storage)`                           |
| `Alchemy.makeCallback` in a Streamsy object: not supported                                   | Supported in shared mode                                                               |
| `objectHandlers(...)`: `Effect<ObjectHandlers, never, Scope>`                                | `Effect<ObjectHandlers, never, Scope \| RuntimeContext>`, from the per-instance Effect |
