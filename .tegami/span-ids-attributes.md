---
packages:
  "group:streamsy": minor
---

## Spans name the projection and stream they belong to

Projection and stream protocol spans now carry `streamsy.*` attributes, so a trace can be joined to the projections and streams of an app:

- `Projection.pass` has `streamsy.projection.id`, `streamsy.projection.inputs` (the stream ids the pass reads), `streamsy.projection.generation` and, for a binding with params, `streamsy.projection.params` (the canonical JSON of the encoded params).
- `Protocol.create`, `Protocol.append`, `Protocol.head`, `Protocol.read`, `Protocol.readNext` and `Protocol.expireIfNeeded` have `streamsy.stream.id`, the stream the operation acts on.

Every span that starts inside a `Projection.pass`, including the handler's own spans, `ViewsSql.process` and in-process protocol spans, also has `streamsy.projection.id`. A read inside a pass therefore names both the projection and the input stream it reads. Other pass attributes stay on the pass span.

The attributes hold ids and route params only, never items, state or message data.
