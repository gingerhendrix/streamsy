---
subject: Saved circuit rows
packages:
  "@streamsy/views": minor
---

## Read a circuit's saved rows with `View.saved`

`View.saved(binding)` is new. It returns the rows that a `View.circuit` or `View.circuitOutputs` binding last committed to its output States, in one call. It does not run the circuit. The binding carries its generation, so a rebuild with a raised generation does not change the caller's code. It is the views counterpart of `Projection.saved`.

`rows` uses the row shape of `LiveSnapshot.rows`: one array for each view, typed by the view's row. A `View.circuitOutputs` binding gives one record of views for each output name. The rows of each view are in encoded row-key order of the output collection's key, the order `View.live` uses. Before the first unit, each view has no rows.

The result has no input offsets. A unit can commit between a read of the checkpoint and a read of the outputs, so the offsets would not always match the rows. Use `Projection.saved` for the offsets.

Routed outputs are not read. A `View.circuitOutputs` binding leaves them out of `rows`. A `View.circuit` binding with a routed output does not type-check, and at run time dies with `PlanCheckFailed` and the new issue code `routed-output-read`.

`CircuitBinding` and `CircuitDeclaration` have a new last type parameter, `Single`, with a default of `false`. `View.circuit` returns `true`, so `View.saved` can tell its binding from a `View.circuitOutputs` binding with one output named `output`.

| Before                                                                                                                    | After                                    |
| ------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------- |
| `DurableState.materialize(DurableState.materialized(Out), (yield* out.at({ ...params, generation: 1 }).collect()).items)` | `yield* View.saved(circuit.at(params))`  |
| `result.rows.goldOrder` (a `Map` by State key)                                                                            | `rows.goldOrder` (an array in key order) |

See [`View.saved`](https://streamsy.dev/docs/reference/views#viewsaved).
