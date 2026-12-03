---
subject: Delete the contract protocol
packages:
  "group:streamsy": minor
---

## Delete the contract protocol and merge `Http.stream` and `Http.state` into `Http.read`

**Breaking change:** The contract fingerprint protocol is deleted. `Http.mount`, `Http.read` and `Http.value` no longer send the `x-streamsy-*-contract` and `x-streamsy-*-version` headers, and no longer check them on a request. The `contract` option, `Http.ContractReadOptions`, the five error classes `ProtocolVersionUnsupported`, `ResumeRejected`, `ContractChanged`, `TransportUnavailable` and `WireEncodeFailed`, the `ServeError` union, `PublicErrorSchema`, and the `@streamsy/http/contract` and `@streamsy/serve/contract` subpaths are deleted. No client in the repository read them. To tell clients that a route's meaning changed, put a version or the projection generation in its URL. `Http.value` keeps its ETag, so a changed value still invalidates a cached one.

**Breaking change:** `Http.stream(address)` and `Http.state(address)` merge into `Http.read(address, options?)`. Without the fingerprint the two were the same read. `Http.read` answers every read failure itself, as `Http.routes` answers it, so its error type is `never`. The `Http.read(id, options)` of 0.17, which read an already resolved id and required `StreamsReader`, becomes internal. Read by address with the new `Http.read`, or serve the protocol with `Http.routes`.

`Http.InvalidParams` stays, and a bad path param still answers 400 with a JSON body. `@streamsy/serve` is now an empty, deprecated package. The codemod `scripts/codemods/0.18-http.ts` renames `Http.stream`, `Http.state` and `Http.ContractReadOptions`, and warns about each `contract` option, contract import, error class and contract header it finds.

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

| Before                                                                                                                           | After                                           |
| -------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `Http.stream(address, options)`, `Http.state(address, options)`                                                                  | `Http.read(address, options)`                   |
| `Http.ContractReadOptions`                                                                                                       | `Http.ReadOptions`                              |
| `Http.mount(Stream, path, { contract })`, `Http.value(s, e, { contract })`                                                       | Drop `contract`. Put a version in the URL       |
| `Http.read(id, options)` with `StreamsReader`                                                                                    | `Http.read(address, options)`, or `Http.routes` |
| `Http.ResumeRejected`, `ContractChanged`, `ProtocolVersionUnsupported`, `TransportUnavailable`, `WireEncodeFailed`, `ServeError` | Deleted. Read the response status               |
| `PublicErrorSchema`, `@streamsy/http/contract`, `@streamsy/serve/contract`                                                       | Deleted                                         |
| `headers: { "x-streamsy-state-version": "1" }` in a browser client                                                               | Drop the header                                 |
