---
packages:
  "group:streamsy": minor
---

## Runners are generic over the binding, and `Projection.Bound` is exported

**Breaking change:** `Projection.run`, `pass`, `follow`, `saved` and `current` now take the bound projection as one type parameter, `<B>(bound: B)`, and compute the state, offsets, error and services from `B`. `Projection.attach` and `ProjectionWakeup.attach` take the declaration the same way. Calls with a value infer the same types as before. Code that passed explicit type arguments to a runner, such as `Projection.run<I, E, R, Q, Result, S>(bound)`, must drop them or pass the binding's type instead.

The new `Projection.Bound` type accepts any bound projection: `declaration.singleton`, `declaration.at(params)` or a `View.circuit` binding. A declaration is not a `Bound`. Use it to write a helper that takes any bound projection. The helper keeps the binding's types, because the runner reads them from `B`.

| Before                                                      | After                                                   |
| ----------------------------------------------------------- | ------------------------------------------------------- |
| No exported type for a bound projection                     | `Projection.Bound`                                      |
| `Projection.run<I, E, R, Q, Result, S, OR>(bound, options)` | `Projection.run(bound, options)` or `Projection.run<B>` |

```ts
const runLogged = <B extends Projection.Bound>(bound: B) =>
  Projection.run(bound).pipe(Effect.tap(Effect.log));

// state is number, and offsets has one key per input of `total`.
const { state, offsets } = yield * runLogged(total.singleton);
```

`Projection.current` takes only `fold` bindings, as before.
