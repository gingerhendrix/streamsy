---
packages:
  "group:streamsy": minor
---

## `DurableState.changes` takes a `txid` and writes no `offset` header

**Breaking change:** `DurableState.changes` writes only the headers of the State protocol and of the upstream `@durable-streams/state` client. The `offset` option is replaced by `txid`, which is written verbatim as the `txid` of every change in the batch that has no `txid` of its own.

| 0.18.0                                                             | Now                                                                    |
| ------------------------------------------------------------------ | ---------------------------------------------------------------------- |
| `changes(source, entries, { offset })`, with `offset: StartOffset` | `changes(source, entries, { txid })`, with `txid: string`              |
| The default `txid` of each change is `<offset>:<index>`            | The default `txid` of each change is the option value, with no suffix  |
| Each change gets `headers.offset` set to the option                | No `headers.offset`                                                    |
| A control without its own `offset` gets the option as `offset`     | A control passes through unchanged and does not count toward any index |
| `upsert` and `remove` accept `headers.from`                        | `from` is gone from `ChangeHeaders` and `EventHeaders`                 |

The default `txid` values change. 0.18 wrote `<offset>:<index>`, so each change in a batch had its own `txid`. Now every change of the batch shares one `txid`, which matches the State protocol's meaning of a transaction id, and a reader can wait for the whole batch with `awaitTxId(txid)`. A stream written by both versions holds both shapes. `txid` is opaque in the protocol, so stored events need no migration. Code that parsed the `:<index>` suffix, or relied on each change having a unique `txid`, must change: tell the changes of a batch apart by `type` and `key`.

A change that passes its own `txid` keeps it. `txid: ""` counts as omitted and writes no `txid`.

```ts
// 0.18.0
DurableState.changes(Workspaces, changes, { offset: offsets.input });

// Now
DurableState.changes(Workspaces, changes, { txid: offsets.input });
```

Code that read `headers.offset` on a change to find its source position reads `headers.txid` instead. Old events still decode: a read keeps `headers.offset`, which the upstream client defines as the event's own stream offset, and drops `headers.from`. `operation: "upsert"` stays. It is an extension of the upstream client, absent from the State protocol text.

In `@streamsy/postgres-cdc`, change and control events carry no `headers.offset`. Snapshot rows and frontier rows carry the append's `Stream-Seq` as their whole `txid`, in place of `<Stream-Seq>:<index>`. Live changes carry the transaction xid as `txid`, as before.

See [`DurableState.changes`](https://streamsy.dev/docs/reference/core/durable-state#durablestatechanges) and [Wire format and redelivery](https://streamsy.dev/docs/reference/postgres-cdc#wire-format-and-redelivery).
