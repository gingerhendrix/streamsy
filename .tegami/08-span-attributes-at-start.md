---
subject: Protocol and projection spans start with their attributes
packages:
  "@streamsy/core": patch
  "@streamsy/projection": patch
---

## Spans carry their attributes from creation

- **Protocol spans:** `Protocol.create`, `Protocol.append`, `Protocol.head`, `Protocol.read`, `Protocol.readNext`, and `Protocol.expireIfNeeded` now set `streamsy.stream.id` when the span starts. Before, the first step inside the operation added it, so an operation interrupted early ended without `streamsy.stream.id`.
- **Projection pass spans:** `Projection.pass` now sets `streamsy.projection.inputs`, `streamsy.projection.generation`, and (for bindings with params) `streamsy.projection.params` when the span starts. Before, a pass interrupted before its first step ended with only `streamsy.projection.id`.

Span names and span counts are unchanged.
