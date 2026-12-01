---
packages:
  "group:streamsy": minor
---

## Stream services return a `StreamHandle`, and no method takes params

**Breaking change:** every stream operation is now a method of a `Streamsy.StreamHandle`, which names one stream, and no method takes a params argument. The service of a [singleton stream](https://streamsy.dev/docs/streams/declare#singleton-streams) is the handle of its one stream. The service of a stream with params is a `Streamsy.StreamFamily`, whose `at(params)` returns a handle. `Streamsy.Api` and every params-first method are removed, with no alias.

`service.at(params)` never throws. When the params cannot form a stream id, each method of the handle fails with `InvalidStreamParams`, as the params-first methods did. A handle also has `address`, an `Effect` of the address of its stream that fails the same way.

`fork(source, options?)` exists only on a handle from `at(params)`. `source` is the params of another stream of the same class. A singleton handle has no `fork`.

| Before                                                     | After                                                                                              |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `notes.append({}, items)`, `notes.read({})`                | `notes.append(items)`, `notes.read()`                                                              |
| `journal.append({ user }, items)`                          | `journal.at({ user }).append(items)`                                                               |
| `journal.fork({ user: "b" }, { user: "a" }, options)`      | `journal.at({ user: "b" }).fork({ user: "a" }, options)`                                           |
| `Streamsy.Api<P, A>`                                       | `Streamsy.StreamFamily<P, A>`, or `Streamsy.StreamHandle<A, E>` for one stream                     |
| `service.route`                                            | The class: `Journal.template`, `Journal.match(id)`                                                 |
| `Streamsy.followFrontier(UserFrontier, { user }, options)` | `Streamsy.followFrontier(frontiers.at({ user }), options)`, with `frontiers = yield* UserFrontier` |
| `Streamsy.awaitFrontier(Accepted, { id }, target)`         | `Streamsy.awaitFrontier(accepted.at({ id }), target)`                                              |

`followFrontier` and `awaitFrontier` take a handle in place of a class and its params, so they no longer require the class service: yield it first. An `awaitFrontier` on a stream without exactly one frontier collection now dies with its `RangeError` inside the Effect, where it threw at the call before.

`Streamsy.frontierStream` takes an optional options argument for a singleton template, as `Streamsy.bytes` does.

```ts
import { Effect } from "effect";

// Before
const program = Effect.gen(function* () {
  const journal = yield* Journal;
  yield* journal.create({ user });
  yield* journal.append({ user }, [entry]);
});

// After
const program = Effect.gen(function* () {
  const mine = (yield* Journal).at({ user });
  yield* mine.create();
  yield* mine.append([entry]);
});
```

A test fake that spreads a service and overrides a method now overrides `at(params)` for a stream with params, or the handle method for a singleton stream.

A `ts-morph` codemod that rewrites service calls from the types exists for migrating downstream code: `x.method(params, ...rest)` becomes `x.at(params).method(...rest)`, and `x.method({}, ...rest)` on a singleton becomes `x.method(...rest)`.

See [Stream handles](https://streamsy.dev/docs/streams/declare#stream-handles), [`Streamsy.StreamHandle`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamhandle) and [`Streamsy.StreamFamily`](https://streamsy.dev/docs/reference/core/streamsy#streamsystreamfamily).
