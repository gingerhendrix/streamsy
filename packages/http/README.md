# @streamsy/http

HTTP for Streamsy. `Http.routes` serves a stream group over the Durable Streams protocol, `Http.mount` serves one stream class at a path you choose, and `Http.serve` runs the routes with graceful live-read draining. `RemoteStreams` reads and writes streams on a remote host, and can [start a State stream from its current rows](https://streamsy.dev/docs/servers/snapshots). Listeners for Bun, Node and Deno are at `@streamsy/http/bun`, `/node` and `/deno`.

```sh
bun add @streamsy/http @streamsy/core effect
```

Host authors use `@streamsy/http/adapter` for the raw protocol program, the stream path service, the shutdown signal and the live WebSocket frames.

## Documentation

- [Servers guide](https://streamsy.dev/docs/servers)
- [API reference](https://streamsy.dev/docs/reference/http/protocol)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
