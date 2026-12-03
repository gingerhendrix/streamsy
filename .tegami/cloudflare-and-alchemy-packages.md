---
subject: Cloudflare and Alchemy packages
packages:
  "group:streamsy": minor
---

## Move the Cloudflare host to `@streamsy/cloudflare` and the Alchemy adapter to `@streamsy/alchemy`

**Breaking change:** `@streamsy/serve/cloudflare` is removed. Its exports move unchanged to the new `@streamsy/cloudflare` package. Install `@streamsy/cloudflare` and change the import path.

**Breaking change:** `@streamsy/serve/alchemy` is removed. The Alchemy adapter moves to `@streamsy/alchemy/cloudflare` in the new `@streamsy/alchemy` package, which has no root entry. It exports only `router`, `objectFetch`, `objectHandlers` and `ObjectHandlers`. It no longer re-exports `Wakeup`, `Wakeups`, `alarmSlotLayer`, `Placement`, `rule`, `ObjectStreams`, `ObjectLink` or their types. In an Alchemy stack, import those from `@streamsy/cloudflare/portable`, because the `@streamsy/cloudflare` root loads `cloudflare:workers`.

`@streamsy/alchemy` names `alchemy` and `@alchemy.run/cloudflare` as required peer dependencies at exactly `2.0.0-beta.87`. `@streamsy/serve` and `@streamsy/cloudflare` no longer name them.

| Before                                                                 | After                                                                                                        |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `import { StreamsyObject, router } from "@streamsy/serve/cloudflare"`  | `import { StreamsyObject, router } from "@streamsy/cloudflare"`                                              |
| `import * as Host from "@streamsy/serve/alchemy"`                      | `import * as Host from "@streamsy/alchemy/cloudflare"`                                                       |
| `Host.router`, `Host.objectFetch`, `Host.objectHandlers`               | Unchanged, from `@streamsy/alchemy/cloudflare`                                                               |
| `Host.Placement`, `Host.rule`, `Host.alarmSlotLayer`                   | `Placement`, `rule`, `alarmSlotLayer` from `@streamsy/cloudflare/portable`                                   |
| `Host.Wakeup`, `Host.Wakeups`, `Host.ObjectStreams`, `Host.ObjectLink` | `Wakeup`, `Wakeups`, `ObjectStreams`, `ObjectLink` from `@streamsy/cloudflare/portable`                      |
| `bun add @streamsy/serve`, for a Cloudflare host                       | `bun add @streamsy/cloudflare`                                                                               |
| `bun add @streamsy/serve alchemy @alchemy.run/cloudflare`, for Alchemy | `bun add @streamsy/alchemy @streamsy/cloudflare alchemy@2.0.0-beta.87 @alchemy.run/cloudflare@2.0.0-beta.87` |

The Effect service keys of the Cloudflare host change from `@streamsy/serve/cloudflare/...` to `@streamsy/cloudflare/...`, for example `@streamsy/cloudflare/AlarmSlot` and `@streamsy/cloudflare/Wakeups`. They exist only in memory, so no stored data changes.

`@streamsy/cloudflare/host` is a new entry point for host authors. It exports the object runtime that `StreamsyObject.make` and the Alchemy adapter share: `acquireObject`, `providedApp`, `unavailable`, `ObjectApp`, `withLinks`, `isReserved`, `resolvePlacement`, `Placement`, `objectTransportError` and `AlarmSlot`. It does not load `cloudflare:workers`.
