---
packages:
  "@streamsy/projection": patch
---

## `Projection.Runnable` names the runner constraint

The runners `run`, `pass`, `follow` and `attach` take any `B extends Runnable`. When a runner gets a declaration instead of a bound projection, the compiler error names `Runnable`. The package now exports that type as `Projection.Runnable`, with a doc comment that explains the error: pass `declaration.singleton` or `declaration.at(params)`. Keep writing `Projection.Bound` as the constraint of your own helpers.

See [Runners](https://streamsy.dev/docs/reference/projection/runners).
