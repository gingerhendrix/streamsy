---
packages:
  "@streamsy/projection": patch
---

## A pass span starts with all its pass attributes

The `Projection.pass` span sets `streamsy.projection.inputs`, `streamsy.projection.generation` and, for a binding with params, `streamsy.projection.params` when it starts. Before, the first step of the pass added them, so a pass interrupted before that step ended with only `streamsy.projection.id`. The span name and the number of spans do not change.
