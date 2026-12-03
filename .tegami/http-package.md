---
subject: HTTP package
packages:
  "group:streamsy": minor
---

## Move `Http` and `RemoteStreams` from `@streamsy/core` to the new `@streamsy/http` package

`@streamsy/http` is a new package for every HTTP part of Streamsy: the protocol routes, the single-stream routes from `@streamsy/serve`, the draining server runner, the Bun, Node and Deno listeners, and the remote client. `@streamsy/core` no longer imports `effect/http`.

**Breaking change:** `@streamsy/core` no longer exports `Http`, and its `@streamsy/core/http` and `@streamsy/core/remote` entry points are removed. `routes` is removed from `@streamsy/core/protocol`. Install `@streamsy/http` and change the imports.

**Breaking change:** The host parts of `Http` move to the new `@streamsy/http/adapter` entry point, with each name at the top level: `app`, `HttpOptions`, `streamPath`, `checkReadOptions`, `ShutdownSignal`, `layerShutdownSignal`, `ShutdownSignalService`, the live socket helpers (`LIVE_SOCKET_PROTOCOL`, `LIVE_PING`, `LIVE_PONG`, `LiveCloseCode`, `openFrame`, `controlFrame`, `nextCursor`, `closeCodeForStatus`, `isLiveUpgrade`, `upgradeRequired` and their types) and `HttpLiveMode`. `Http` keeps `routes`, `RoutesOptions`, `Access`, `read`, `ReadOptions` and `securityHeaders`.

| Before                                                             | After                                                                        |
| ------------------------------------------------------------------ | ---------------------------------------------------------------------------- |
| `import { Http } from "@streamsy/core"`                            | `import { Http } from "@streamsy/http"`                                      |
| `import { RemoteStreams } from "@streamsy/core/remote"`            | `import { RemoteStreams } from "@streamsy/http"`                             |
| `import { routes } from "@streamsy/core/protocol"`                 | `import { routes } from "@streamsy/http/adapter"`                            |
| `import { ShutdownSignal, streamPath } from "@streamsy/core/http"` | `import { ShutdownSignal, streamPath } from "@streamsy/http/adapter"`        |
| `Http.app`, `Http.ShutdownSignal`, `Http.layerShutdownSignal`      | `app`, `ShutdownSignal`, `layerShutdownSignal` from `@streamsy/http/adapter` |
| `Http.openFrame`, `Http.LiveCloseCode` and the other live frames   | The same names from `@streamsy/http/adapter`                                 |
| `Http.routes`, `Http.read`, `Http.securityHeaders`                 | Unchanged, from `@streamsy/http`                                             |
| `bun add @streamsy/core`, for HTTP routes or the remote client     | `bun add @streamsy/http @streamsy/core`                                      |

The script `scripts/codemods/0.18-http.ts` in the Streamsy repository rewrites these imports, and the renames in the next note. Run `bun scripts/codemods/0.18-http.ts <path>` from a Streamsy checkout. It prints each spot it cannot rewrite.
