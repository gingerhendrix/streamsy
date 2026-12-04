---
packages:
  "group:streamsy": minor
---

## A stream class has one address static, `address`

**Breaking change:** the class statics `at`, `resolve` and `singleton` are removed from stream classes. Use `address`. There are no aliases.

| 0.18.0                   | Now                                                                                   |
| ------------------------ | ------------------------------------------------------------------------------------- |
| `Drafts.at(params)`      | `Drafts.address(params)`                                                              |
| `Notes.singleton`        | `Notes.address()`                                                                     |
| `Drafts.resolve(params)` | `(yield* Drafts).at(params).address`, an Effect that fails with `InvalidStreamParams` |
| `typeof Drafts.at`       | `typeof Drafts.address`                                                               |

`address(params)` returns the address with the service key, which `Http.read`, `DurableState.changes`, `Streamsy.token` and projection inputs read. It throws a `RangeError` whose `cause` is the `InvalidStreamParams` when a param cannot form a stream id. On a singleton stream, `address()` takes no params and returns one cached object. `address({})` still compiles there.

The route's own `address`, which returned the address without the service key, is replaced on the class by this one. Code that called `Notes.address({})` now gets the keyed address, which is a subtype of the old result.

`StreamHandle.address` now has the type of the class's `address`, so the handle of a State stream keeps its `collections`. `StreamHandle`, `ForkableStreamHandle`, `StreamFamily`, `StreamSingleton` and `StreamService` take the address type as a new last type parameter, with the plain `StreamAddress` as its default.

Projections, State tables, view circuits and `View.live` keep `singleton` and `at(params)`. On the stream service, `(yield* Notes).singleton` and `(yield* Drafts).at(params)` give handles. On the class, `address` gives addresses.

See [Templates and addresses](https://streamsy.dev/docs/streams/declare#templates-and-addresses) and [`Streamsy.Class`](https://streamsy.dev/docs/reference/core/streamsy).
