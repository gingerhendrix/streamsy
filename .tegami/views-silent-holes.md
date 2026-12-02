---
packages:
  "group:streamsy": minor
---

## Close four silent holes in Views

**Breaking change:** Four Views declarations that compiled and returned wrong rows now read the field, fail to compile, or fail the plan check.

- **Field names.** A row field named `kind`, `path` or `scope` read the expression's own IR property, so `select` dropped it and `row.kind.eq(...)` threw a `TypeError`. Every name other than the 16 operation names (`eq`, `ne`, `in`, `gt`, `gte`, `lt`, `lte`, `and`, `or`, `not`, `add`, `isPresent`, `unwrap`, `orElse`, `asc`, `desc`) is now a row field. `View.field` still works, and is needed only for those 16 names. `TypedExpression<T>` no longer intersects the IR `Expression` type. Signatures that take any expression use the new `AnyExpression` type.
- **Join alias.** The `as` of `join` and `leftJoin` no longer compiles when it names a field of the left row, which the joined value replaced. A left row that has the alias as a field at run time, through a union row type or a cast, fails the unit with `ViewDataFault`.
- **`&&` in `where`.** `a && b` returns `b`, so `a` was lost. `where` now also takes a non-empty list of predicates, which it conjoins into the same plan node as `a.and(b)`. The plan hash of `a.and(b)` does not change.
- **`top` tie-breaker.** The final `top` term passed when its field name ended in `id`. It must now be `View.key.asc()`, or the ascending key field of a source with only `where` filters between it and `top`. A non-key field such as `rankId` now fails with `PlanCheckFailed` (`unstable-top-order`), and a key named `slug` now passes.

Stored plan hashes do not change, except for a circuit whose `top` changes its final term to `View.key.asc()`. Such a circuit needs a new `generation`.

| Before                                                                          | After                                                             |
| ------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `select((row) => ({ kind: row.kind }))` drops `kind`                            | Returns `{ kind }`                                                |
| `View.field(row.lineage, "path")`                                               | `row.lineage.path`, or `View.field` as before                     |
| `Expression & CommonOperations<T> & ...` in hovers and errors                   | `CommonOperations<T> & ...`. `AnyExpression` names any expression |
| `join(other, { as: "total", ... })` replaces the left `total`                   | Compile error: `join alias "total" is a field of the left row`    |
| `where((row) => row.total.gte(10) && row.paid.eq(true))` keeps only the second  | `where((row) => [row.total.gte(10), row.paid.eq(true)])`          |
| `top({ by: (row) => [row.score.desc(), row.rankId.asc()] })` on a non-key field | `top({ by: (row) => [row.score.desc(), View.key.asc()] })`        |
| `top({ by: (row) => [row.id.asc()] })` after a join or `select`                 | `top({ by: () => [View.key.asc()] })`                             |
| `top({ by: (row) => [row.slug.asc()] })` on a source keyed by `slug` fails      | Passes                                                            |

```ts
import { View } from "@streamsy/views";

// Before
const ranked = entries
  .join(teams, { as: "details", on: (entry, team) => entry.team.eq(team.id) })
  .where((row) => row.score.gte(1) && row.details.active.eq(true))
  .top({ by: (row) => [row.score.desc(), row.id.asc()], limit: 1 });

// After
const ranked = entries
  .join(teams, { as: "details", on: (entry, team) => entry.team.eq(team.id) })
  .where((row) => [row.score.gte(1), row.details.active.eq(true)])
  .top({ by: (row) => [row.score.desc(), View.key.asc()], limit: 1 });
```

See [Build relations](https://streamsy.dev/docs/views/relations) and [Expressions and `View.fn`](https://streamsy.dev/docs/views/expressions).
