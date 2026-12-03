# @streamsy/cloudflare

Cloudflare Worker routing and Durable Object hosts for Streamsy: `StreamsyObject`, `router`, placement, object links, live sockets and wakeups over each object's alarm.

```sh
bun add @streamsy/cloudflare @streamsy/core effect
```

`@streamsy/cloudflare/portable` exports everything except `StreamsyObject`, and does not load `cloudflare:workers`. Import from it in code that Node or Bun also loads, such as an Alchemy stack.

`@streamsy/cloudflare/host` is for host authors. It holds the object runtime that `StreamsyObject.make` and `@streamsy/alchemy` share.

## Documentation

- [Cloudflare guide](https://streamsy.dev/docs/servers/cloudflare)
- [API reference](https://streamsy.dev/docs/reference/cloudflare)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
