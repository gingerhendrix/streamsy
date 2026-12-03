---
subject: Shared alarm mode for Alchemy objects
packages:
  "group:streamsy": minor
---

## Alchemy objects share their alarm with Alchemy callbacks

**Breaking change:** `objectHandlers` from `@streamsy/alchemy/cloudflare` now books the object's wakeups through one Alchemy callback named `streamsy/wakeups`. `layer` no longer provides `AlarmSlot`. The object can register its own callbacks with `Alchemy.makeCallback` beside it. The object's `alarm` handler runs the wakeup pass, as before.

The name `streamsy/wakeups` is stored with each pending job. It is fixed from this release on. Do not register an app callback with that name.

To keep Streamsy as the only owner of the native alarm, pass `alarm: AlarmSlot.native(state.raw.storage)`. In that exclusive mode the host registers no callback, and the object must not call `Alchemy.makeCallback` or `scheduleEvent`. An object that moves from exclusive to shared mode keeps its pending wakeups: its next native alarm runs the pass, which books the callback job.

**Breaking change:** `objectHandlers` now also requires Alchemy's `RuntimeContext`. Call it in the object's per-instance Effect, which provides it.

`@streamsy/cloudflare/portable` is a new entry point. It exports everything in the `@streamsy/cloudflare` root except `StreamsyObject` and its types, and it does not load `cloudflare:workers`. Alchemy imports the Worker module in Node when it plans or deploys a stack, and the root fails to load there. Import `Placement`, `rule`, `Wakeup`, `Wakeups`, `AlarmSlot`, `ObjectStreams`, `ObjectLink` and their types from `@streamsy/cloudflare/portable` in an Alchemy stack. See [Alchemy](https://streamsy.dev/docs/reference/alchemy/cloudflare).

| Before                                                                                    | After                                                                                  |
| ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `layer: Layer.mergeAll(storage, AlarmSlot.native(state.raw.storage))` in `objectHandlers` | `layer: storage`. Shared mode, through the `streamsy/wakeups` callback                 |
| Streamsy as the only owner of the native alarm                                            | `layer: storage, alarm: AlarmSlot.native(state.raw.storage)`                           |
| `Alchemy.makeCallback` in a Streamsy object: not supported                                | Supported in shared mode                                                               |
| `import { Placement, Wakeup } from "@streamsy/cloudflare"` in an Alchemy stack            | `import { Placement, Wakeup } from "@streamsy/cloudflare/portable"`                    |
| `objectHandlers(...)`: `Effect<ObjectHandlers, never, Scope>`                             | `Effect<ObjectHandlers, never, Scope \| RuntimeContext>`, from the per-instance Effect |
