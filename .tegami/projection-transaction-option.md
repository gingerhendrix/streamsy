---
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
import { Effect } from "effect";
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

See [Projection guarantees](https://streamsy.dev/docs/projections/commits) and [Constructors](https://streamsy.dev/docs/reference/projection/constructors).
