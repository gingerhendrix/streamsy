---
subject: Start remote State readers from a snapshot
packages:
  "@streamsy/http": minor
  "@streamsy/projection": minor
---

## Start a remote State reader from the current rows

A remote reader starting a Durable State stream from the beginning can now receive the current rows in one response instead of replaying the full history. After that response, it follows the stream as before. Storage does not change.

On the server, pass the tables to serve to `Http.routes`:

```ts
Http.routes(group, {
  prefix: "/streams",
  access: "read",
  snapshots: [StateTable.snapshots(WorkspaceTable)],
});
```

On the client, set the new `RemoteStreams` option:

```ts
RemoteStreams.layer(group, { baseUrl, snapshot: "materialized" });
```

`@streamsy/sync`, `View.live`, and `Streams.follow` need no other change. A server without a snapshot source for the stream falls back to the ordinary history read, so setting the client option first is safe. Use it for readers that keep rows, not for projections that process every individual change.

In the owner process, `table.snapshot()` on a bound `StateTable` syncs the table and returns every row with the offset to follow from.

See [Start from a snapshot](https://streamsy.dev/docs/servers/snapshots).
