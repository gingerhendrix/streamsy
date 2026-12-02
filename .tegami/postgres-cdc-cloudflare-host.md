---
packages:
  "@streamsy/postgres-cdc": minor
---

## Run the connector in a Cloudflare Durable Object with `CdcHost`

`CdcHost.make` from the new entry point `@streamsy/postgres-cdc/cloudflare` hosts one connector in one SQLite-backed Durable Object. Pass the object's `state.storage`, the connector's own options as `connector`, and the storage of the output and the slot record as `storageLayer`, for example `DurableObjectStorage.layer(streams, { client: { storage: state.storage } })`. The host builds `PostgresCdc.layer` itself and returns five members that the object calls from its constructor, `alarm()` and `fetch()`:

- `start` stores a start flag, arms a watchdog alarm and starts the connector. It also restarts a connector in state `failed`.
- `resume` starts the connector again in each new instance of the object, from the slot record, with no new snapshot.
- `alarm` starts the connector when this instance runs none, then arms the next alarm. It creates the new instance after a deploy or an eviction.
- `stop({ dropSlot })` clears the flag and the alarm and closes the connector. With `dropSlot: true` it also drops the replication slot, so Postgres keeps no WAL for it.
- `status` returns a JSON report without reading the output stream: the connector's state, generation, LSN and last failure, the instance and its `version` label, the last start and the next alarm. It reports `waiting-for-slot` while another connection holds the slot, and `failed` with `tag: "Defect"` when the connector's fiber dies.

```ts
import { CdcHost } from "@streamsy/postgres-cdc/cloudflare";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { Effect, Redacted } from "effect";

const host = Effect.runSync(
  CdcHost.make({
    storage: state.storage,
    connector: {
      url: Redacted.make(env.CDC_URL),
      publication: "app_changes",
      slot: "app_changes_slot",
      output: AppDb.singleton,
    },
    storageLayer: DurableObjectStorage.layer(streams, { client: { storage: state.storage } }),
  }),
);
```

`PostgresCdc.dropSlot(url, slot)` drops a replication slot on a new connection, on any runtime that `pg` supports. It returns `"dropped"`, or `"absent"` when Postgres has no slot with that name, and it retries while a walsender still holds the slot. Stop the connector first.

`PostgresFault` and `PostgresCdc.Failure` have a new optional `sqlState` field with the Postgres SQLSTATE, when the server reported one. Compare it in place of parsing `message`.

The host is experimental: CI runs it in local workerd, and its deployed behaviour on Cloudflare is tested by hand.

`examples/postgres-cdc-durable-object` is a complete Worker with the host. See [Run in a Durable Object](https://streamsy.dev/docs/postgres-cdc/durable-object) and the [`./cloudflare` reference](https://streamsy.dev/docs/reference/postgres-cdc#streamsypostgres-cdccloudflare).
