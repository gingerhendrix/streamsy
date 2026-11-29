---
packages:
  "@streamsy/core": minor
---

## Read a subset of State collections

**Breaking change:** Typed State readers now skip well-formed changes to collections they do not declare instead of failing with `DecodeFault`. `read` and `follow` still advance `nextOffset` on pages where every change in the batch is skipped.

Set `strict: true` in `Streamsy.state` or `StreamAddress.state` options to keep failing undeclared collection changes with `DecodeFault`. See [Read and fold rows](https://streamsy.dev/docs/streams/durable-state#read-and-fold-rows).

## Record source positions with `Streamsy.Frontier` and `Streamsy.Token`

- **`Streamsy.Frontier` and `Streamsy.frontier`:** Add `Streamsy.frontier` (`{ schema: Streamsy.Frontier, key: "stream" }`) to a State declaration's collections under any name to record `{ stream, offset }` rows showing which source offsets the stream reflects. `@streamsy/postgres-cdc`, projections with `frontier: true`, and `View.circuit` with `frontier: true` write these rows automatically.
- **`Streamsy.Token` and `Streamsy.token`:** Use `Streamsy.token(address, appendResult)` after an append to return a `{ stream, offset }` confirmation token, and `Streamsy.Token` to declare it in a response schema.

See [Frontier rows](https://streamsy.dev/docs/streams/durable-state#frontier-rows), [`Streamsy.Frontier`](https://streamsy.dev/docs/reference/core/streamsy#streamsyfrontier-and-streamsyfrontier), and [`Streamsy.Token`](https://streamsy.dev/docs/reference/core/streamsy#streamsytoken-and-streamsytoken).

## Follow remote streams over SSE

Set `live: "sse"` on `RemoteStreams.layer` or `RemoteStreams.layerProtocol` to reuse a scoped Server-Sent Events connection across live `readNext` calls. The layer serializes same-stream reads, reconnects from the requested offset after EOF or transport failure, and closes idle connections. Long-poll remains the default. See [Live reads over SSE](https://streamsy.dev/docs/servers/remote#live-reads-over-sse).

## Tell a redelivered append from a conflict with `AppendConflict.reason`

`AppendConflict` adds an optional `reason`: `"sequence"` when `Stream-Seq` does not sort after the last one, and `"content-type"` when the content type differs. A writer retrying with the same `Stream-Seq` can treat `"sequence"` as a duplicate.

Streamsy HTTP servers emit this reason in the new `stream-conflict-reason` response header on 409 responses, and `RemoteStreams` decodes it back (responses without the header leave `reason` absent). The header is recorded in the frozen wire fixture; if your server sets CORS headers, expose `stream-conflict-reason`. See [`AppendConflict`](https://streamsy.dev/docs/reference/core/errors#appendconflict).
