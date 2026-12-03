# Streamsy

An Effect implementation of the [Durable Streams](https://durablestreams.com)
protocol: typed stream refs, checkpointed projections, SQL storage, and
hosts for Bun and Cloudflare.

Documentation: [streamsy.dev](https://streamsy.dev)

## Packages

| Package                                                     | What it gives you                                                              |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------ |
| [`@streamsy/core`](packages/core/README.md)                 | Protocol, typed refs, stream services, memory Layer                            |
| [`@streamsy/http`](packages/http/README.md)                 | HTTP routes, a draining server, Bun, Node and Deno listeners, remote client    |
| [`@streamsy/storage`](packages/storage/README.md)           | SQLite storage for Bun and Durable Objects, plus Postgres and MySQL            |
| [`@streamsy/projection`](packages/projection/README.md)     | Checkpointed projections with named stream, rows and value outputs             |
| [`@streamsy/serve`](packages/serve/README.md)               | Deprecated. The contract re-exports until the contract is deleted              |
| [`@streamsy/cloudflare`](packages/cloudflare/README.md)     | Cloudflare Worker router, Durable Object hosts, object links, wakeups          |
| [`@streamsy/alchemy`](packages/alchemy/README.md)           | Alchemy adapters for the Cloudflare host                                       |
| [`@streamsy/views`](packages/views/README.md)               | Incremental views over State collections on SQLite, Postgres, MySQL, or memory |
| [`@streamsy/postgres-cdc`](packages/postgres-cdc/README.md) | Postgres logical replication into a State stream                               |
| [`@streamsy/sync`](packages/sync/README.md)                 | Experimental optimistic sync, with an Effect UI adapter                        |

All ten packages share one version. `effect` 4 is a peer dependency. See
[docs/releasing.md](docs/releasing.md) for the release process.

## Quick start

```sh
bun add @streamsy/core effect
```

```ts
import { Effect, Schema } from "effect";
import { MemoryStorage, Streamsy } from "@streamsy/core";

class Events extends Streamsy.json<Events>()("Readme/Events", "events", {
  schema: Schema.String,
}) {}
const program = Effect.gen(function* () {
  const events = yield* Events;
  yield* events.create();
  yield* events.append(["hello"]);
  return yield* events.collect();
});
await Effect.runPromise(program.pipe(Effect.provide(MemoryStorage.layer(Streamsy.group(Events)))));
```

Read the [docs](https://streamsy.dev/docs) for the full guide. The examples
below show complete applications, from a plain HTTP host to served projections.

## Examples

- [Memory server](examples/memory-server/README.md): the smallest Bun host,
  backed by one process-local memory store and exercised with `curl`.
- [Issue tracker](examples/issue-tracker-demo/README.md): a complete application
  with conditional writes, SQLite persistence, and live browser collections.
- [Foldkit issue tracker with Views](examples/issue-tracker-demo-foldkit-views/README.md)
  reads browser-local Views snapshots and confirms writes by offset.
- [Hacker News newest](examples/hackernews-newest-stream/README.md): a Bun
  server, a projection, and a browser client on the official Durable Streams
  client.
- [Bugsy](examples/bugsy/README.md): an issue tracker with five workspace
  inputs in two checkpointed SQLite projections, with output streams and HTTP
  routes.
- [Hex board](examples/hex-board/README.md): a whole game board kept as fold
  state in the checkpoint transaction, with SQLite restart tests.
- [Yjs editor](examples/yjs-editor/README.md): a collaborative ProseMirror editor
  with shareable room links, a Durable Streams Yjs provider, and a durable
  compaction fold on Cloudflare Workers and Durable Objects.
- [Fold agent](examples/fold-agent/README.md): an agent loop whose durable log
  lives in Streamsy and fences competing writers by offset.

## Development

```sh
bun install
bun run typecheck
bun run lint
bun run test:unit
bun run test:conformance
```

## License

MIT
