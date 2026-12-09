---
packages:
  "group:streamsy": minor
---

## `Protocol.bindOwned` binds streams over a local protocol with their `Owned` markers

`Protocol.bindOwned(protocol, group)` from `@streamsy/core/protocol` is `Protocol.bind` for a local protocol layer. Its output is `Streamsy.Host<G>`: each stream service and its `Streamsy.Owned` marker, as a storage layer's own `layer(group)` gives. Use it when a host binds several groups over one protocol layer that it was given:

```ts
const protocol = BunStorage.layerProtocol(options);
const storage = Layer.mergeAll(
  protocol,
  Protocol.bindOwned(protocol, orders),
  Protocol.bindOwned(protocol, wakes),
);
```

`protocol` must provide the `StorageOwner` that its reader and writer use, as every `layerProtocol` of a storage package does. A remote protocol provides no owner, so passing one is a compile error. `Protocol.bind` still gives no markers. The projection's owner checks still run.

`asOwned` stays in `@streamsy/core/testing`, for a test that builds a stream service by hand.

## `ProjectionWakeup.attach` states its services as `Projection.attach` does

The `next` and `run` effects of a `ProjectionWakeup.attach` wakeup now require the same service type that the `Projection.attach` Layer of the declaration requires. A generic function that takes a declaration can provide the services of one to the other with no type assertion. The `Streamsy.Owned` markers of the triggers remain a separate requirement.

**Breaking change (types only):** `next` now lists the services of the handler and of `bindingRetry.onExhausted`, as `run` does. Code that provides `run` with all of its services and `next` with fewer no longer compiles. Provide both with the same services. `StreamsyObject` hosts already do.
