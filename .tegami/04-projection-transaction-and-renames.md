---
subject: Projection transactions, renames and runners
packages:
  "group:streamsy": minor
---

## Replace `commit:` with `transaction: true`

**Breaking change:** The `commit` field of the projection constructors and the `Commit` namespace are removed from `@streamsy/projection`, with no alias. A projection says `transaction: true` when its unit must land in the storage owner's transaction. Without it, the constructor decides how the unit lands:

| Constructor                         | Without `transaction`                                                                                                                      | With `transaction: true`                                                                     |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------- |
| `fold`                              | State and offsets are saved in one compare-and-set                                                                                         | State and offsets are saved in the owner's transaction                                       |
| `emit`, `mapAccum`, `mapAccumBatch` | The input range and the output producer positions are pinned before the append. A retry appends no item twice                              | Output appends and the checkpoint commit together. Every output must be on the storage owner |
| `process`                           | At least once. The range is pinned, the handler runs, then the offsets are saved. A crash between the two repeats the handler on the range | Handler writes through the owner's client commit with the checkpoint                         |

A `fold` or `process` with a frontier stream (`frontier: Stream`) pins its producer positions on the default path, as the emit kinds do.

`transaction` accepts only `true`, so `false` and a computed boolean are type errors. A projection with `transaction: true` requires `StorageOwner`. One without it requires `CheckpointStore`. `cleanup`, `prepare` and the outputs of `process` require `transaction: true`. They are type errors without it, and `build` throws a `RangeError` for JavaScript callers. A definition that still has a `commit` property throws `RangeError("Projection <id>: commit was removed. Use transaction: true, or delete the field.")`.

`cleanup` runs in the owner's transaction on `Projection.forget` and `Projection.retire`, on every constructor with `transaction: true`. It replaces `Commit.transactionWithCleanup`.

`Commit.withCompensation` and `Commit.make` are removed with no replacement. For storage that Streamsy does not ship, build a `CheckpointStore` with `fromStore` from `@streamsy/projection/checkpoint`. The root exports `HandlerFailed`, `Folded`, `Emitted`, `Accumulated` and `OutputBatch` are removed. A bound projection has `writePath` in place of `commit`.

Stored records do not change. A 0.17 checkpoint, its pending unit and its producer positions load unchanged, and producer ids keep their `/v1` suffix. A record with a pending unit cannot be resumed by a declaration that does not pin, so let a binding finish its pending unit before you add `transaction: true` to it. Otherwise the next pass fails with `InvalidRecord` in phase `load`.

| Before                                                      | After                                               |
| ----------------------------------------------------------- | --------------------------------------------------- |
| `commit: Commit.transaction`                                | `transaction: true`                                 |
| `commit: Commit.checkpoint`, or no `commit` on `fold`       | Delete the line                                     |
| `commit: Commit.producer`                                   | Delete the line                                     |
| `commit: Commit.atLeastOnce`                                | Delete the line                                     |
| `commit: Commit.transactionWithCleanup(f)`                  | `transaction: true, cleanup: f`                     |
| `Commit.withCompensation(c, f)`                             | Removed                                             |
| `Commit.make({ ... })`                                      | A `CheckpointStore` from `fromStore`                |
| `import { Commit, Projection } from "@streamsy/projection"` | `import { Projection } from "@streamsy/projection"` |
| `binding.commit`                                            | `binding.writePath`                                 |

```ts
import { Projection } from "@streamsy/projection";

// Before
const tripled = Projection.emit({
  id: "tripled",
  inputs: { numbers: Numbers },
  outputs: { tripled: Tripled },
  commit: Commit.producer,
  emit: ({ item }) => ({ tripled: [item * 3] }),
});

const issueRows = Projection.process({
  id: "issue-rows",
  inputs: { events: Events },
  commit: Commit.transactionWithCleanup((key) => clearRows(key)),
  process: Projection.each((entry) => applyRow(entry)),
});

// After
const tripled = Projection.emit({
  id: "tripled",
  inputs: { numbers: Numbers },
  outputs: { tripled: Tripled },
  emit: ({ item }) => ({ tripled: [item * 3] }),
});

const issueRows = Projection.process({
  id: "issue-rows",
  inputs: { events: Events },
  transaction: true,
  cleanup: (key) => clearRows(key),
  process: Projection.each((entry) => applyRow(entry)),
});
```

A definition object built before the call widens `transaction: true` to `boolean`. Write `transaction: true as const` there, or pass the object literal to the constructor.

See [Guarantees and transactions](https://streamsy.dev/docs/projections/guarantees) and [Constructors](https://streamsy.dev/docs/reference/projection/constructors).

## Rename `Projection.read` to `Projection.saved` and four colliding names

**Breaking change:** `Projection.read` is now `Projection.saved`, with no alias. Its span is `Projection.saved`. It still returns the `state` and `offsets` of the last saved checkpoint. Before the first run it returns the declared initial state and the start of each input. It does not move until a runner commits a unit. To fold the inputs' tail now, use `Projection.current`.

**Breaking change:** Four names in `@streamsy/projection` change, with no aliases.

- `unit.key` is now `unit.idempotencyKey`. It is the same value, stable across retries of one unit. The new name keeps it apart from `Projection.key(bound)`, which returns the projection's identity.
- The `PassResult` status `"progress"` is now `"committed"`. A pass returns it when it committed one unit. `"caught-up"` and `"source-closed"` do not change.
- The declaration field `retry` is now `bindingRetry`, on the five constructors, `View.circuit` and `View.circuitOutputs`. Its `schedule`, `maxAttempts` and `onExhausted` do not change. A declaration that still has a `retry` property throws `RangeError("Projection <id>: retry was renamed to bindingRetry.")`. The `retry` options of `Projection.follow`, `Projection.decide` and `View.live`, and the `ProjectionRetry` reference, keep their names.
- The `ProjectionFault` phase `"process"` is now `"handler"`. The other phases, `"load"`, `"read"`, `"pin"` and `"checkpoint"`, do not change. The `process` constructor, its `process` field and the `process` method of a bound projection keep their names.

Stored records do not change.

| Before                                                   | After                                                           |
| -------------------------------------------------------- | --------------------------------------------------------------- |
| `Projection.read(bound)`                                 | `Projection.saved(bound)`                                       |
| Span name `Projection.read`                              | Span name `Projection.saved`                                    |
| `unit.key`                                               | `unit.idempotencyKey`                                           |
| `result.status === "progress"`                           | `result.status === "committed"`                                 |
| `Projection.process({ ..., retry: { maxAttempts: 3 } })` | `Projection.process({ ..., bindingRetry: { maxAttempts: 3 } })` |
| `fault.phase === "process"`                              | `fault.phase === "handler"`                                     |
| `new ProjectionFault({ phase: "process", reason })`      | `new ProjectionFault({ phase: "handler", reason })`             |

```ts
// Before
const { state } = yield * Projection.read(total);
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  retry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.key)),
});

// After
const { state } = yield * Projection.saved(total);
const rows = Projection.process({
  id: "rows",
  inputs: { events: Events },
  bindingRetry: { maxAttempts: 3 },
  process: Projection.each((entry, unit) => applyRow(entry, unit.idempotencyKey)),
});
```

## Stop a binding on any failure whose `isRetryable` is `false`

**Breaking change:** An attached runner now stops a binding when its handler fails with any error whose `isRetryable` is the boolean `false`, as core's `isRetryableFault` reads it. Before, only a `ProjectionFault`, a `StorageFault` or an error that carried the `NonRetryable` marker stopped it. Any other error retried with backoff and no attempt limit.

A handler error that already has `isRetryable: false` therefore stops its binding on the first failure, where it retried in 0.17. To keep retrying it, remove the field or make it `true`. A stopped binding resumes after `registry.retry` or a restart, as before.

The `NonRetryable` marker stays exported and still stops a binding. A binding stopped by the marker or by a custom error's `isRetryable: false` flag stores the reason `NonRetryableHandler` and is not counted as exhausted, so `onExhausted` does not run. A non-retryable `ProjectionFault` keeps its own reason tag, and a non-retryable `StorageFault` stores `None` as its reason.

| Before                                                          | After                                                          |
| --------------------------------------------------------------- | -------------------------------------------------------------- |
| A handler error with `isRetryable: false` retries without limit | It stops the binding, with stored reason `NonRetryableHandler` |
| A handler error with `[NonRetryable]: true` stops the binding   | No change                                                      |

```ts
import { Schema } from "effect";

class Rejected extends Schema.TaggedError<Rejected>()("Rejected", {
  message: Schema.String,
}) {
  // Stops the binding under Projection.attach. No NonRetryable marker is needed.
  readonly isRetryable = false;
}
```

## Runners are generic over the binding, and `Projection.Bound` is exported

**Breaking change:** `Projection.run`, `pass`, `follow`, `saved` and `current` now take the bound projection as one type parameter, `<B>(bound: B)`, and compute the state, offsets, error and services from `B`. `Projection.attach` and `ProjectionWakeup.attach` take the declaration the same way. Calls with a value infer the same types as before. Code that passed explicit type arguments to a runner, such as `Projection.run<I, E, R, Q, Result, S>(bound)`, must drop them or pass the binding's type instead.

The new `Projection.Bound` type accepts any bound projection: `declaration.singleton`, `declaration.at(params)` or a `View.circuit` binding. A declaration is not a `Bound`. Use it to write a helper that takes any bound projection. The helper keeps the binding's types, because the runner reads them from `B`. `Projection.current` takes only `fold` bindings, as before.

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

See [Runners](https://streamsy.dev/docs/reference/projection/runners) and [Faults](https://streamsy.dev/docs/reference/projection/faults).
