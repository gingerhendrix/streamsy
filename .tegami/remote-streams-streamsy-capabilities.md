---
packages:
  "@streamsy/http": minor
---

## `RemoteStreams` accepts `capabilities: "streamsy"`

`RemoteStreams.layer` and `RemoteStreams.layerProtocol` accept `capabilities: "streamsy"`. It states that the server is a Streamsy server and turns on both `expectedOffset` and `producer`, so fenced and producer appends reach the server:

```ts
RemoteStreams.layer(group, { baseUrl, capabilities: "streamsy" });
```

The object form, `capabilities: { expectedOffset, producer }`, still works. Both flags still default to off, because a third-party Durable Streams server can ignore the headers and accept a fenced append without the fence.

When the capabilities refuse an append, the `NotSupported` error now names the option to set, for example `Stream orders does not support producer. Set capabilities: "streamsy" or capabilities.producer on RemoteStreams when the server enforces it`. `NotSupported` has a new optional `hint` field that holds this text. `feature` and the wire header do not change.

`ObjectStreams.layer` in `@streamsy/cloudflare` sets `capabilities: "streamsy"`.

See [Connect to a remote server](https://streamsy.dev/docs/servers/remote#capabilities).
