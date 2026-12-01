---
packages:
  "group:streamsy": minor
---

## Find the Durable State API on `DurableState`

**Breaking change:** The State controls, guards, codecs and types moved from `StreamAddress` to `DurableState`, so one namespace of `@streamsy/core` now holds the Durable State protocol. `StreamAddress` keeps no copy and there is no alias. The names that started with `State` or `state` lose that prefix, and the wire types take an `Event` suffix, so they do not clash with the `Upsert`, `Delete` and `Change` entries that you pass to `changes`. `StreamAddress` keeps the address constructors `json`, `state` and `bytes`, and the types `StreamAddress` and `StateAddress`.

**Breaking change:** `DurableState.changes` now takes `(source, entries, options?)`. `source` is anything with `collections`, so you can pass the `Streamsy.state` class itself instead of an address bound with `at(params)`. A bound address and a `StreamAddress.state` address still work. The `options` argument moved to the end and is optional, so the `{}` placeholder goes away.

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
