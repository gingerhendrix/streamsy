---
packages:
  "group:streamsy": minor
---

## The service of a singleton stream holds its handle as `singleton`

**Breaking change:** `yield* Notes` on a singleton stream class no longer returns the stream handle. It returns a `Streamsy.StreamSingleton`, which has `owner`, `wire` and `singleton`. `singleton` is the `StreamHandle`. Add `.singleton` where you use the service as a handle. There is no alias.

| 0.18.0                                     | Now                                                        |
| ------------------------------------------ | ---------------------------------------------------------- |
| `const notes = yield* Notes`               | `const notes = (yield* Notes).singleton`                   |
| `Effect.flatMap(Notes, (n) => n.create())` | `Effect.flatMap(Notes, (n) => n.singleton.create())`       |
| `Streamsy.awaitFrontier(yield* Wake, ...)` | `Streamsy.awaitFrontier((yield* Wake).singleton, ...)`     |
| `Layer.succeed(Notes, handle)` in a test   | `Layer.succeed(Notes, { owner, wire, singleton: handle })` |

The service of a stream with params does not change: `(yield* Drafts).at(params)` gives the handle. Both services now name the handle the same way, with `singleton` or `at(params)`. `Streamsy.StreamSingleton` is exported from `@streamsy/core`, and `Streamsy.StreamService` selects it for a template without a `:name`.

See [Stream handles](https://streamsy.dev/docs/streams/declare#stream-handles) and [`Streamsy.StreamSingleton`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamsingleton).
