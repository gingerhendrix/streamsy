---
subject: CdcHost watchdog wakeup
packages:
  "@streamsy/postgres-cdc": minor
---

## `CdcHost` no longer writes the Durable Object alarm

**Breaking change:** `CdcHost.Host` loses `alarm` and gains `wakeup`, a `Wakeup` that the `Wakeups` scheduler from `@streamsy/cloudflare` runs. `CdcHost.HostStorage` loses `getAlarm`, `setAlarm` and `deleteAlarm`. There is no alias. `start` and `stop` now reconcile the scheduler instead of writing the alarm, so `stop` no longer deletes an alarm that another wakeup, such as stream expiry, still needs. `@streamsy/postgres-cdc` still does not depend on `@streamsy/cloudflare`: `CdcHost.Wakeup` is a structural copy of its `Wakeup` type.

The watchdog is named `streamsy/postgres-cdc/<key>`. While the start flag is set, it is due one `alarmEvery` after its last check. `status.alarmAt` is now the watchdog's next deadline, and is `null` when no scheduler runs `wakeup`.

`CdcHost.layer(options)` and `CdcHost.wakeup` are new, for a `StreamsyObject`. `CdcHost.layer` takes the options of `make` without `storageLayer`, and builds the connector over the output storage and slot record in its context. It resumes when the flag is set, and closes the connector with its scope. `CdcHost.Host` is also the service key of the host. See [Run in a Durable Object](https://streamsy.dev/docs/postgres-cdc/durable-object) and the [`./cloudflare` reference](https://streamsy.dev/docs/reference/postgres-cdc#streamsypostgres-cdccloudflare).

| Before                                                      | After                                                                                                                                                                          |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `alarm() { return Effect.runPromise(host.alarm) }`          | `const scheduler = Wakeups.make([host.wakeup]).pipe(Effect.provide(AlarmSlot.native(ctx.storage)))`, scoped for the instance's lifetime, then `alarm()` runs `scheduler.alarm` |
| `CdcHost` in a `StreamsyObject`: not supported              | `layer: (state) => CdcHost.layer({ storage: state.storage, connector }).pipe(Layer.provideMerge(storage))` and `wakeups: [CdcHost.wakeup]`                                     |
| `HostStorage` with `get`, `put` and the three alarm methods | `HostStorage` with `get` and `put`. `state.storage` still satisfies it                                                                                                         |
| `status.alarmAt` read the object's alarm                    | `status.alarmAt` is the watchdog's next deadline. The object's alarm can be earlier, for another wakeup                                                                        |
| Span `CdcHost.alarm`                                        | Span `CdcHost.wakeup`                                                                                                                                                          |
