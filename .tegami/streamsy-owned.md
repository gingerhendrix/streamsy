---
packages:
  "group:streamsy": minor
---

## A stream that must share the projection's storage owner needs `Streamsy.Owned`

**Breaking change (types only):** three projection wirings work only when a stream is on the projection's own storage owner. They now require a new marker type, `Streamsy.Owned<S>`, for that stream, so a wrong wiring is a compile error where it used to fail at run time:

| Wiring                                                                                   | Requires                     | Before                                    |
| ---------------------------------------------------------------------------------------- | ---------------------------- | ----------------------------------------- |
| A named output or the frontier stream of a `transaction: true` projection or State table | `Streamsy.Owned<S>` for each | Defect at `Projection.attach` layer build |
| A routed output of `Projection.process`                                                  | `Streamsy.Owned<S>`          | Defect in the first unit that opens it    |
| A trigger of `ProjectionWakeup.attach`                                                   | `Streamsy.Owned<S>` for each | `RangeError` at attach                    |

`Owned` has no runtime value. `Streamsy.Host<G>`, the output type of every local storage layer (`MemoryStorage.layer`, `BunStorage.layer`, `SqlStorage.layer`, `DurableObjectStorage.layer`), now includes `Streamsy.Owned<S>` for each stream of the group. `RemoteStreams.layer`, `Protocol.bind` and Cloudflare object links give none. Code that wires these streams through a local storage layer compiles unchanged. `Projection.attach` triggers need no marker.

What you may need to change:

- A context type that you list by hand, for example `Effect.context<StorageOwner | Workspaces>()` that you later provide to a transactional projection, needs `Streamsy.Owned<Workspaces>` too.
- A layer that binds streams with `Protocol.bind` over a local storage layer gives no markers. Use the storage layer's own `layer(group)`, such as `BunStorage.layer(group, options)`, in place of `layerProtocol` and `Protocol.bind`.
- A test that binds streams by hand over a local owner can add the markers with the new `asOwned(layer)` from `@streamsy/core/testing`.
- A type annotation that spells out `Streamsy.Host<G>` for a remote layer now fails. Use `Streamsy.Services<G>`.

The runtime checks stay. The types cannot reject `Layer.merge` of two local hosts, which gives one `StorageOwner` and the markers of both, so the projection still checks each stream's owner and dies with the same messages.

See [`Streamsy.Owned`](https://streamsy.dev/docs/reference/core/streamsy#streamsyowned).
