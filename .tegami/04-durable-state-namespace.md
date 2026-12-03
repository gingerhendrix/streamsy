---
subject: Durable State namespace
packages:
  "group:streamsy": minor
---

## Find the Durable State API on `DurableState`

**Breaking change:** State controls, guards, codecs and types moved from `StreamAddress` to `DurableState` in `@streamsy/core`, with no copy or alias left behind. Names that began with `State` or `state` drop that prefix, and wire types take an `Event` suffix so they do not clash with the `Upsert`, `Delete` and `Change` entries passed to `changes`.

`StreamAddress` keeps the address constructors `json`, `state` and `bytes`, along with the `StreamAddress` and `StateAddress` types.

**Breaking change:** `DurableState.changes` now takes `(source, entries, options?)`. Pass any value with `collections` as `source`, including a `Streamsy.state` class directly instead of an address bound with `at(params)`. Bound addresses and `StreamAddress.state` addresses still work, and the optional `options` argument moves to the end so the `{}` placeholder goes away.

| Before                                                                                                       | After                                                        |
| ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------ |
| `StreamAddress.reset`, `snapshotStart`, `snapshotEnd`                                                        | `DurableState.reset`, `snapshotStart`, `snapshotEnd`         |
| `StreamAddress.isControl`, `isChange`, `isUpsert`                                                            | `DurableState.isControl`, `isChange`, `isUpsert`             |
| `StreamAddress.stateChange`                                                                                  | `DurableState.changeCodec`                                   |
| `StreamAddress.stateControl`                                                                                 | `DurableState.controlCodec`                                  |
| `StreamAddress.StateUpsert`, `StateDelete`, `StateChange`                                                    | `DurableState.UpsertEvent`, `DeleteEvent`, `ChangeEvent`     |
| `StreamAddress.StateControl`, `StateControlName`                                                             | `DurableState.Control`, `ControlName`                        |
| `StreamAddress.StateEvent`                                                                                   | `DurableState.Event`                                         |
| `StreamAddress.StateHeaders`                                                                                 | `DurableState.EventHeaders`                                  |
| `StreamAddress.StateKey`                                                                                     | `DurableState.Key`                                           |
| `StreamAddress.Collection`, `Collections`, `ValidCollections`                                                | `DurableState.Collection`, `Collections`, `ValidCollections` |
| `StreamAddress.CollectionsChange`, `CollectionsEvent`, `CollectionsEncodedChange`, `CollectionsEncodedEvent` | `DurableState.` with the same names                          |
| `StreamAddress.CollectionsDecodingServices`, `CollectionsEncodingServices`                                   | `DurableState.` with the same names                          |
| `DurableState.changes(Workspace.at(params), {}, entries)`                                                    | `DurableState.changes(Workspace, entries)`                   |
| `DurableState.changes(address, { offset }, entries)`                                                         | `DurableState.changes(address, entries, { offset })`         |

```ts
import { DurableState, StreamAddress } from "@streamsy/core";

// Before
const events = DurableState.changes(Workspace.at(params), {}, [
  StreamAddress.reset(),
  DurableState.upsert("issue", issue),
]);

// After
const events = DurableState.changes(Workspace, [
  DurableState.reset(),
  DurableState.upsert("issue", issue),
]);
```

See [`DurableState`](https://streamsy.dev/docs/reference/core/durable-state) and [Write changes](https://streamsy.dev/docs/streams/durable-state#write-changes).
