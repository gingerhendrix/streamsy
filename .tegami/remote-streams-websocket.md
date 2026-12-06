---
packages:
  "group:streamsy": minor
---

## `RemoteStreams` reads live over WebSockets

`RemoteStreams.layer` and `RemoteStreams.layerProtocol` accept `live: "websocket"`. `readNext` and the live phase of `follow` then hold one socket for each stream, using the `streamsy-live.v1` extension that `StreamsyObject.make({ live: { websocket } })` serves. An idle reader no longer keeps a Durable Object awake.

In this mode the layer also requires `Socket.WebSocketConstructor` from `effect/socket`:

```ts
RemoteStreams.layer(group, { baseUrl, live: "websocket" }).pipe(
  Layer.provide([FetchHttpClient.layer, Socket.layerWebSocketConstructorGlobal]),
);
```

- A host that answers `426`, such as Bun, Node or Deno, is read with long-poll. The client tries the upgrade again after 5 minutes.
- A dropped socket fails `readNext` with a retryable `TransportFault`. `Streams.follow` reconnects from its offset.
- `headers` are sent on the handshake. That needs a constructor that accepts them, such as `BunSocket.layerWebSocketConstructor`. The global constructor fails with a `configuration` fault.
- A value typed as `RemoteStreams.Options` now gives a layer that requires the constructor. Provide one, or type the value more narrowly.

`live: "long-poll"` and `live: "sse"` do not change.

See [Follow streams over WebSockets](https://streamsy.dev/docs/servers/cloudflare/live-sockets).
