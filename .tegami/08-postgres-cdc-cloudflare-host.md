---
subject: Postgres CDC in Cloudflare Durable Objects
packages:
  "@streamsy/postgres-cdc": minor
---

## Run the connector in a Cloudflare Durable Object with `CdcHost`

`CdcHost.make` from the new `@streamsy/postgres-cdc/cloudflare` entry point hosts one connector inside one SQLite-backed Durable Object. Pass the object's `state.storage`, the connector options as `connector`, and the storage layer for the output and slot record as `storageLayer` (for example `DurableObjectStorage.layer(streams, { client: { storage: state.storage } })`).

The host builds `PostgresCdc.layer` internally and returns five methods for your Durable Object's constructor, `alarm()` and `fetch()` handlers:

- `start` stores a start flag, arms a watchdog alarm and starts the connector. It also restarts a connector in state `failed`.
- `resume` restarts the connector in each new object instance from its slot record without a new snapshot.
- `alarm` starts the connector when this instance runs none, then arms the next alarm. This wakes a new instance after a deploy or eviction.
- `stop({ dropSlot })` clears the flag and alarm and closes the connector. With `dropSlot: true` it also drops the replication slot so Postgres stops retaining WAL for it.
- `status` returns a JSON report without reading the output stream, including state, generation, LSN, last failure, instance `version` label, last start and next alarm. It reports `waiting-for-slot` while another connection holds the slot, and `failed` with `tag: "Defect"` when the connector fiber dies.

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

`PostgresCdc.dropSlot(url, slot)` drops a replication slot over a new connection on any runtime that `pg` supports. It returns `"dropped"` or `"absent"`, and retries while a walsender still holds the slot. Stop the connector first.

`PostgresFault` and `PostgresCdc.Failure` gain an optional `sqlState` field holding the Postgres SQLSTATE when the server reports one. Compare `sqlState` instead of parsing `message`.

CI runs the host in local workerd, and deployed behaviour on Cloudflare is tested by hand. `examples/postgres-cdc-durable-object` provides a complete Worker example. See [Run in a Durable Object](https://streamsy.dev/docs/postgres-cdc/durable-object) and the [`./cloudflare` reference](https://streamsy.dev/docs/reference/postgres-cdc#streamsypostgres-cdccloudflare).
