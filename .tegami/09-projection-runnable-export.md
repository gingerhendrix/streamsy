---
subject: Export `Projection.Runnable`
packages:
  "@streamsy/projection": patch
---

## `Projection.Runnable` names the runner constraint

`Projection.run`, `Projection.pass`, and `Projection.follow` accept any bound projection `B extends Runnable`. When you pass a declaration instead of a bound projection, the compiler error names `Runnable`. `@streamsy/projection` now exports that type as `Projection.Runnable`, with a doc comment explaining that you should pass `declaration.singleton` or `declaration.at(params)`. Keep using `Projection.Bound` as the constraint in your own helper functions.

See [Runners](https://streamsy.dev/docs/reference/projection/runners).
