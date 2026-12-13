---
packages:
  "@streamsy/core": patch
---

## Protocol spans start with their stream id

`Protocol.create`, `Protocol.append`, `Protocol.head`, `Protocol.read`, `Protocol.readNext` and `Protocol.expireIfNeeded` set `streamsy.stream.id` when the span starts. Before, the first step of the operation added it, so an operation interrupted before that step ended its span without the stream id. The span names and the number of spans do not change.
