---
packages:
  "@streamsy/core": minor
---

## Follow remote streams over SSE

Set `live: "sse"` on `RemoteStreams.layer` or `RemoteStreams.layerProtocol` to reuse a Server-Sent Events connection across live reads. The layer reconnects from the requested offset and closes idle connections. Long-poll remains the default. See [Live reads over SSE](https://streamsy.dev/docs/servers/remote#live-reads-over-sse).
