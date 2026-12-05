---
packages:
  "group:streamsy": minor
---

## `DurableState.changes` takes a `position` and writes no `offset` header

**Breaking change:** `DurableState.changes` writes only the headers of the State protocol and of the upstream `@durable-streams/state` client. A source position goes into the default `txid` and nowhere else.

| 0.18.0                                                             | Now                                                                   |
| ------------------------------------------------------------------ | --------------------------------------------------------------------- |
| `changes(source, entries, { offset })`, with `offset: StartOffset` | `changes(source, entries, { position })`, with `position: string`     |
| Each change gets `headers.offset` set to the option                | No `headers.offset`. The default `txid` is still `<position>:<index>` |
| A control without its own `offset` gets the option as `offset`     | A control passes through unchanged                                    |
| `upsert` and `remove` accept `headers.from`                        | `from` is gone from `ChangeHeaders` and `EventHeaders`                |

The default `txid` values are byte-identical to 0.18, so readers that wait on `txid` need no change. A change that passes its own `txid` no longer carries the position at all.

```ts
// 0.18.0
DurableState.changes(Workspaces, changes, { offset: offsets.input });

// Now
DurableState.changes(Workspaces, changes, { position: offsets.input });
```

Code that read `headers.offset` on a change to find its source position reads the prefix of `headers.txid` instead. Old events still decode: a read keeps `headers.offset`, which the upstream client defines as the event's own stream offset, and drops `headers.from`. `operation: "upsert"` stays. It is an extension of the upstream client, absent from the State protocol text.

In `@streamsy/postgres-cdc`, change and control events carry no `headers.offset`. Snapshot rows and frontier rows carry the append's `Stream-Seq` as the prefix of their default `txid`. Live changes carry the transaction xid as `txid`, as before.

See [`DurableState.changes`](https://streamsy.dev/docs/reference/core/durable-state#durablestatechanges) and [Wire format and redelivery](https://streamsy.dev/docs/reference/postgres-cdc#wire-format-and-redelivery).
