---
packages:
  "@streamsy/http": minor
  "@streamsy/projection": minor
---

## Start a remote State reader from the current rows

A remote reader that starts a Durable State stream from the beginning can now get the current rows in one response, in place of the whole history. It then follows the stream as before. Storage does not change.

On the server, pass the tables that you want to serve to `Http.routes`:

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

`@streamsy/sync`, `View.live` and `Streams.follow` need no other change. A server without a source for the stream sends the history, so the option is safe to set first. Use it for readers that keep rows, and not for a projection that handles each change.

In the owner process, `table.snapshot()` on a bound `StateTable` syncs the table and returns every row with the offset to follow from.

See [Start from a snapshot](https://streamsy.dev/docs/servers/snapshots).
