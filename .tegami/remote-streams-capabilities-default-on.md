---
packages:
  "group:streamsy": minor
---

## `RemoteStreams` capabilities default to on

**Breaking change:** `capabilities.expectedOffset` and `capabilities.producer` on `RemoteStreams.layer` and `RemoteStreams.layerProtocol` now default to `true`. The expected server is a Streamsy server, which enforces both. An append with `expectedOffset` or `producer` now sends its headers unless the matching flag is `false`.

A caller that relied on the old default against a third-party Durable Streams server now sends the headers. Such a server can ignore them and accept a fenced append without the fence. To keep the old behavior, set both flags to `false`:

```ts
RemoteStreams.layer(group, { baseUrl, capabilities: { expectedOffset: false, producer: false } });
```

Against a Streamsy server, remove `capabilities: { expectedOffset: true, producer: true }`. It is now the default.

When a flag is `false`, the append still fails with `NotSupported` before any request. The error now names the flag, for example `Stream orders does not support producer. capabilities.producer is false on RemoteStreams. Remove it or set it to true when the server enforces it`. `NotSupported` in `@streamsy/core` has a new optional `hint` field that holds this text. `feature` and the wire header do not change.

`ObjectStreams.layer` in `@streamsy/cloudflare` no longer sets `capabilities`. It keeps the default, with both flags on, as before.

See [Connect to a remote server](https://streamsy.dev/docs/servers/remote#capabilities).
