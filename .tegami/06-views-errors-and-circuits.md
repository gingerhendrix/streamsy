---
subject: Views errors and single-output View.circuit
packages:
  "group:streamsy": minor
---

## Views errors say what happened and where

`PlanCheckFailed` now has a message, with one line for each issue: the circuit output and view, the operator, the path, the message and the code. Before, its message was empty.

**Breaking change:** Every declaration mistake now throws `PlanCheckFailed`, in place of `RangeError` or `ViewFault`. This covers `View.from`, `View.fn`, `View.circuit`, `View.circuitOutputs`, `View.live` and `View.local`. The new issue codes are `missing-parameter`, `unwrapped-output`, `duplicate-output-state`, `missing-output-view`, `unknown-output`, `unknown-output-collection`, `frontier-collection-target`, `no-output`, `routed-view-mismatch`, `invalid-option` and `unknown-collection` (plus `routed-output-read` for `View.saved`). `unsupported-sql-plan` splits into `non-equality-join` and `conflicting-source`. A `PlanIssue` is located as `ViewDataFault` locates a row: in place of `nodeId` it has `output` (the circuit output route, absent for live and local views), `view` (the view name, where it was the JSON plan name of a circuit view, such as `["output","top"]`) and `operator` (such as `top/0`, or `source`). `path` is the field within the operator, such as `orderBy`, in place of the plan index `nodes[1].orderBy`. `view` and `operator` are absent for an issue of the declaration as a whole. The `unstable-top-order` message says to end with `View.key.asc()`, and names the source key field when only `where` calls sit between the source and `top`. The `RangeError`s that `@streamsy/projection` throws for removed options (`version`, `commit`, `retry`) or a `frontier` mistake are unchanged.

**Breaking change:** `View.circuit` takes only `output` and has one signature, so the compiler reports a wrong view at its own field, for example `Property '"view row does not fit the output collection"' is missing`, in place of "No overload matches this call" at `output`. A circuit with several outputs uses `View.circuitOutputs`, with the same definition as before.

**Breaking change:** `PlanChanged` is renamed `ViewPlanChanged`, the name of its tag. In place of `namespace` it has the circuit `id`, the `generation` and the encoded `params`.

**Breaking change:** `ViewDataFault.reason` is a tagged error, one of `AbsentValue`, `TypeMismatch`, `NumericOverflow`, `KeyMismatch`, `InvalidKey`, `DuplicateOutputKey`, `AffectedKeysExceeded` (with `limit`), `UnroutableRow`, `FunctionFailed` (with `fn`, `version` and `cause`) and `AliasShadowsField` (with `alias`). Narrow it with `Effect.catchReason("ViewDataFault", tag, ...)`. In place of `node` the fault has `output` (the circuit output route, absent for live and local views), `view` and `operator`, such as `project/0` or `source`. A `View.fn` that throws now fails with `FunctionFailed`, which stops an attached binding; before, a throw other than `TypeError` was a retryable `ViewFault` with no location.

**Breaking change:** `ViewFault` is removed. A call on a closed local circuit or host fails with `ViewClosed { id }`. Params that do not re-encode, an operator store outside the owner transaction, an unsupported SQL dialect and any other engine error are defects, and a local call no longer turns a defect into a failure. `View.migrate` fails with `SqlError | StorageFault`: a stored layout newer than this release is a `StorageFault` that is not retryable, and a MySQL migration lock not acquired in 30 seconds is a retryable one. `CircuitError` is `ViewPlanChanged | ViewDataFault | ProjectionFault`. `View.live` readers fail with `LiveError`, `ViewDataFault | ProjectionFault`, and `View.local` calls with `LocalError`, `ViewDataFault | ViewClosed`.

**Breaking change:** `ViewPlanChanged`, `ViewDataFault`, `ViewClosed` and `PlanCheckFailed` have an `isRetryable` getter that returns `false`, so `isRetryableFault` reads them. The views errors no longer carry `[NonRetryable]: true`. An attached binding still stops on them without a retry, because projection now stops a binding on any failure whose `isRetryable` is `false`. Read `error.isRetryable` or `isRetryableFault(error)` in place of `error[NonRetryable]`.

`@streamsy/sync` catches `ViewClosed` and `ViewDataFault`, and also a defect, for each query: the query gets a `Sync.Failure` (tag `"SyncFailure"`) and the other queries keep running.

| Before                                                                  | After                                                                        |
| ----------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `instanceof PlanChanged`, `fault.namespace`                             | `instanceof ViewPlanChanged`, `fault.id`, `fault.generation`, `fault.params` |
| `Effect.catchTag("ViewPlanChanged", ...)`                               | Unchanged                                                                    |
| `fault.reason === "duplicate output key"`, `fault.reason.includes(...)` | `Effect.catchReason("ViewDataFault", "DuplicateOutputKey", ...)`             |
| `fault.node`, `fault.view === '["output","row"]'`                       | `fault.operator`, `fault.output === "output"`, `fault.view === "row"`        |
| `Effect.catchTag("ViewFault", ...)` on a local call                     | `Effect.catchTag("ViewClosed", ...)`                                         |
| `Effect.catchTag("ViewFault", ...)` on a circuit or `View.migrate`      | `ViewDataFault`, `StorageFault`, or a defect                                 |
| `expect(declare).toThrow(RangeError)`                                   | `expect(declare).toThrow(PlanCheckFailed)`                                   |
| `View.circuit({ outputs: { a, b }, views: { a: {...}, b: {...} } })`    | `View.circuitOutputs({ outputs: { a, b }, views: { a: {...}, b: {...} } })`  |
| `View.migrate`: `Effect<void, SqlError \| ViewFault, StorageOwner>`     | `Effect<void, SqlError \| StorageFault, StorageOwner>`                       |
| `View.live` reader error `CircuitError`                                 | `LiveError`                                                                  |
| `fault[NonRetryable] === true` on a views error                         | `fault.isRetryable === false`                                                |

```ts
import { Effect } from "effect";
import { View } from "@streamsy/views";

// Before
const circuit = View.circuit({ id: "shop", params, outputs: { summary, feed }, views });
const recovered = run.pipe(
  Effect.catchTag("ViewDataFault", (fault) =>
    fault.reason.startsWith("maxAffectedKeys") ? Effect.void : Effect.fail(fault),
  ),
);

// After
const circuit = View.circuitOutputs({ id: "shop", params, outputs: { summary, feed }, views });
const recovered = run.pipe(
  Effect.catchReason("ViewDataFault", "AffectedKeysExceeded", () => Effect.void),
);
```

See [Faults](https://streamsy.dev/docs/reference/views#faults) and [`View.circuit`](https://streamsy.dev/docs/reference/views#viewcircuit-and-viewcircuitoutputs).
