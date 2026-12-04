---
subject: HTTP package and @streamsy/serve removal
packages:
  "group:streamsy": minor
---

## Remove `@streamsy/serve` and move HTTP to `@streamsy/http`

`@streamsy/http` is a new package for every HTTP part of Streamsy: the protocol routes, the single-stream routes from `@streamsy/serve`, the draining server runner, the Bun, Node and Deno listeners, and the remote client. `@streamsy/core` no longer imports `effect/http`.

**Breaking change:** `@streamsy/serve` is removed. 0.17.0 is its last release, and it will be deprecated on npm. Its exports move to `@streamsy/http`, `@streamsy/cloudflare`, `@streamsy/alchemy` and `@streamsy/storage/deno`, and its contract protocol is deleted. Remove `@streamsy/serve` from your `package.json` and install the packages that replace the imports you use.

**Breaking change:** `@streamsy/core` no longer exports `Http`, and its `@streamsy/core/http` and `@streamsy/core/remote` entry points are removed. `routes` is removed from `@streamsy/core/protocol`. Install `@streamsy/http` and change the imports.

**Breaking change:** The host parts of `Http` move to the new `@streamsy/http/adapter` entry point, with each name at the top level: `app`, `routes`, `securityHeaders`, `HttpOptions`, `streamPath`, `checkReadOptions`, `ShutdownSignal`, `layerShutdownSignal`, `ShutdownSignalService`, the live socket helpers (`LIVE_SOCKET_PROTOCOL`, `LIVE_PING`, `LIVE_PONG`, `LiveCloseCode`, `openFrame`, `controlFrame`, `nextCursor`, `closeCodeForStatus`, `isLiveUpgrade`, `upgradeRequired` and their types) and `HttpLiveMode`. `Http` keeps `routes`, `RoutesOptions`, `Access`, `read`, `ReadOptions` and `securityHeaders` (with `Http.read` changed as described below).

**Breaking change:** The `Serve` namespace of `@streamsy/serve` merges into `Http` from `@streamsy/http`. `Serve.route` becomes `Http.get` (because `Http.route` beside `Http.routes` would differ by one letter) and `Serve.layer` / `Serve.LayerOptions` become `Http.serve` / `Http.ServeOptions` (after the `HttpRouter.serve` that it wraps with the drain). `Serve.mount`, `Serve.params`, `Serve.value`, `Serve.teardown`, `Serve.ValueOptions` and `Serve.InvalidParams` move onto `Http` with the same names. The trace span names of the routes change from `Serve.*` to `Http.*`.

**Breaking change:** The Bun, Node and Deno listeners move from `@streamsy/serve/bun`, `/node` and `/deno` to `@streamsy/http/bun`, `/node` and `/deno`. `@effect/platform-bun`, `@effect/platform-node` and `@effect/platform-deno` are optional peer dependencies of `@streamsy/http`, as they were of `@streamsy/serve`.

**Breaking change:** `nodeSqliteCompat` moves from `@streamsy/serve/deno` to the new `@streamsy/storage/deno` entry point, beside the storage that opens the database. It behaves as before. `@streamsy/http/deno` exports only the Deno listener, its options and its defaults. The root of `@streamsy/storage` still never loads `node:sqlite`.

From a Streamsy checkout, run `bun scripts/codemods/0.18-http.ts <path>` to rewrite the HTTP imports, `Serve.x` to `Http.x`, `Serve.stream`/`Serve.state` to `Http.read`, and `nodeSqliteCompat` to `@streamsy/storage/deno`. It adds `@streamsy/http` (and `@streamsy/storage` when rewriting `nodeSqliteCompat`) to `package.json`, and removes `@streamsy/serve` once nothing in that folder imports `@streamsy/serve` or `@streamsy/serve/contract` (it does not rewrite `@streamsy/serve/cloudflare` or `@streamsy/serve/alchemy`, so migrate those imports too). It prints a warning for each spot it cannot rewrite.

| Before                                                                      | After                                                                                                            |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `"@streamsy/serve": "^0.17.0"` in `dependencies`                            | `"@streamsy/http"`, `"@streamsy/cloudflare"` or `"@streamsy/alchemy"` at `^0.18.0`                               |
| `bun add @streamsy/core`, for HTTP routes or the remote client              | `bun add @streamsy/http @streamsy/core`                                                                          |
| `import { Http } from "@streamsy/core"`                                     | `import { Http } from "@streamsy/http"`                                                                          |
| `import { Serve } from "@streamsy/serve"`                                   | `import { Http } from "@streamsy/http"`                                                                          |
| `import { RemoteStreams } from "@streamsy/core/remote"`                     | `import { RemoteStreams } from "@streamsy/http"`                                                                 |
| `import { routes } from "@streamsy/core/protocol"`                          | `import { routes } from "@streamsy/http/adapter"`                                                                |
| `import { ShutdownSignal, streamPath } from "@streamsy/core/http"`          | `import { ShutdownSignal, streamPath } from "@streamsy/http/adapter"`                                            |
| `Http.app`, `Http.ShutdownSignal`, `Http.layerShutdownSignal`               | `app`, `ShutdownSignal`, `layerShutdownSignal` from `@streamsy/http/adapter`                                     |
| `Http.openFrame`, `Http.LiveCloseCode` and the other live frame helpers     | The same names from `@streamsy/http/adapter`                                                                     |
| `Serve.mount`, `Serve.params`, `Serve.value`, `Serve.teardown`              | `Http.mount`, `Http.params`, `Http.value`, `Http.teardown`                                                       |
| `Serve.route(path, handler)`                                                | `Http.get(path, handler)`                                                                                        |
| `Serve.layer(routes, options)`, `Serve.LayerOptions`                        | `Http.serve(routes, options)`, `Http.ServeOptions`                                                               |
| `Serve.InvalidParams`, `Serve.ValueOptions`                                 | `Http.InvalidParams`, `Http.ValueOptions`                                                                        |
| `Http.routes`, `Http.securityHeaders`                                       | Unchanged, from `@streamsy/http`                                                                                 |
| `import { listener } from "@streamsy/serve/bun"` (or `/node`, `/deno`)      | `import { listener } from "@streamsy/http/bun"` (or `/node`, `/deno`)                                            |
| `import { listener, nodeSqliteCompat } from "@streamsy/serve/deno"`         | `import { listener } from "@streamsy/http/deno"` and `import { nodeSqliteCompat } from "@streamsy/storage/deno"` |
| `Deno.nodeSqliteCompat`, for `import * as Deno from "@streamsy/serve/deno"` | `nodeSqliteCompat` from `@streamsy/storage/deno`                                                                 |

See the [upgrade guide](https://streamsy.dev/docs/upgrading#017-to-018) (for HTTP, Cloudflare, Alchemy and CDC migration tables), [Expose streams over HTTP](https://streamsy.dev/docs/servers/http), [`Http` reference](https://streamsy.dev/docs/reference/http/http) and [Deno reference](https://streamsy.dev/docs/reference/http/deno).

## Delete the contract protocol and merge `Serve.stream` and `Serve.state` into `Http.read`

**Breaking change:** The contract fingerprint protocol is deleted. `Http.mount`, `Http.read` and `Http.value` no longer send the `x-streamsy-*-contract` and `x-streamsy-*-version` headers, and no longer check them on a request. The `contract` option, the five error classes `ProtocolVersionUnsupported`, `ResumeRejected`, `ContractChanged`, `TransportUnavailable` and `WireEncodeFailed`, the `ServeError` union, `PublicErrorSchema`, and the `@streamsy/serve/contract` subpath are deleted. No client in the repository read them. To tell clients that a route's meaning changed, put a version or the projection generation in its URL. `Http.value` keeps its ETag, so a changed value still invalidates a cached one.

**Breaking change:** `Serve.stream(address)` and `Serve.state(address)` merge into `Http.read(address, options?)`, with `Http.ReadOptions` in place of `Serve.ReadOptions`. Without the fingerprint the two were the same read. `Http.read` answers every read failure itself, as `Http.routes` answers it, so its error type is `never`. The `Http.read(id, options)` of 0.17, which read an already resolved id and required `StreamsReader`, becomes internal. Read by address with the new `Http.read`, or serve the protocol with `Http.routes`.

`Http.InvalidParams` stays, and a bad path param still answers 400 with a JSON body.

What changes on the wire for `mount` and `read` routes:

| Case                                                         | Before                                                                  | After                                |
| ------------------------------------------------------------ | ----------------------------------------------------------------------- | ------------------------------------ |
| Every response                                               | Carries `x-streamsy-*-contract` and `x-streamsy-*-version`              | Durable Streams headers only         |
| Request with a stale fingerprint or another version          | 409 `ResumeRejected`, `ContractChanged` or `ProtocolVersionUnsupported` | No such check                        |
| `GET` at an offset on an absent or removed stream            | 409 `ResumeRejected`, `history-unavailable`                             | 404 or 410, as `Http.routes` answers |
| Invalid offset                                               | 409 `ResumeRejected`, `invalid-offset`                                  | 400, as `Http.routes` answers        |
| `x-streamsy-state-reset: snapshot`                           | 400                                                                     | Header ignored                       |
| Storage failure                                              | 503 JSON `TransportUnavailable`                                         | 500, as `Http.routes` answers        |
| `Http.value` result that cannot be encoded                   | 500 JSON `WireEncodeFailed`                                             | 500 with a text body                 |
| The `contract` option on `mount`, `stream`, `state`, `value` | Changes the fingerprint                                                 | Removed                              |

| Before                                                                                                                            | After                                             |
| --------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `Serve.stream(address, options)`, `Serve.state(address, options)`, `Serve.ReadOptions`                                            | `Http.read(address, options)`, `Http.ReadOptions` |
| `Serve.mount(Stream, path, { contract })`, `Serve.value(s, e, { contract })`                                                      | Drop `contract`. Put a version in the URL         |
| `Http.read(id, options)` with `StreamsReader`                                                                                     | `Http.read(address, options)`, or `Http.routes`   |
| `Serve.ResumeRejected`, `ContractChanged`, `ProtocolVersionUnsupported`, `TransportUnavailable`, `WireEncodeFailed`, `ServeError` | Deleted. Read the response status                 |
| `PublicErrorSchema`, `@streamsy/serve/contract`                                                                                   | Deleted                                           |
| `headers: { "x-streamsy-state-version": "1" }` in a browser client                                                                | Drop the header                                   |
