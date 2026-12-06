---
packages:
  "group:streamsy": minor
---

## Spans name the projection and stream they belong to

Three spans now carry `streamsy.*` attributes, so a trace can be joined to the projections and streams of an app:

- `Projection.pass` has `streamsy.projection.id`. Once the pass picks a unit, it also has `streamsy.projection.inputs` (the stream ids the pass reads), `streamsy.projection.generation` and, for a binding with params, `streamsy.projection.params` (the canonical JSON of the encoded params). A projection with one input also gets `streamsy.stream.id`. A projection with several inputs does not.
- `Protocol.append` has `streamsy.stream.id`, the stream it appends to.
- `ViewsSql.process` has `streamsy.views.namespace`, the circuit binding's state namespace.

Every span that starts inside a `Projection.pass`, including the handler's own spans, `ViewsSql.process` and in-process `Protocol.append`, also has `streamsy.projection.id`. Other pass attributes stay on the pass span.

The attributes hold ids only, never items, state or message data. A pass that finds no input carries only `streamsy.projection.id`.
