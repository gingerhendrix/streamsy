---
subject: Views relations, expressions and compiler errors
packages:
  "@streamsy/views": minor
---

## Close four silent holes in Views

**Breaking change:** Four Views declarations that compiled and returned wrong rows now read the field, fail to compile, or fail the plan check.

- **Field names.** A row field named `kind`, `path` or `scope` read the expression's own IR property, so `select` dropped it and `row.kind.eq(...)` threw a `TypeError`. Every name other than the 16 operation names (`eq`, `ne`, `in`, `gt`, `gte`, `lt`, `lte`, `and`, `or`, `not`, `add`, `isPresent`, `unwrap`, `orElse`, `asc`, `desc`) is now a row field. `View.field` still works, and is needed only for those 16 names. `TypedExpression<T>` no longer intersects the IR `Expression` type. Signatures that take any expression use the new `AnyExpression` type.
- **Join alias.** The `as` of `join` and `leftJoin` no longer compiles when it names a field of the left row, which the joined value replaced. A left row that has the alias as a field at run time, through a union row type or a cast, fails the unit with `ViewDataFault` (`AliasShadowsField`).
- **`&&` in `where`.** `a && b` returns `b`, so `a` was lost. `where` now also takes a non-empty list of predicates (`Predicates`), which it conjoins into the same plan node as `a.and(b)`. The plan hash of `a.and(b)` does not change.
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

## Read a relation's inputs and row type through `View`

**Breaking change:** `Relation` and `RoutedView` no longer have the `rowType`, `expression` and `inputs` properties. They are behind a symbol that the package does not export. Read the input map with `View.inputs(relation)` and name the row type with `View.Row<typeof relation>`. `View.Any` is the type of any relation or routed view, for code that took `Pick<Relation<unknown>, "expression" | "inputs" | "rowType">`. The plan expression has no public replacement. Stored plan hashes do not change.

**Breaking change:** The package no longer exports the `Reference<T>` and `BooleanExpression` aliases. Use `TypedExpression<T>` and `TypedExpression<boolean>`, which they were equal to.

`View.Row` lets a hand-written output schema check itself against the view that fills it: `Schema.Struct({ ... }) satisfies Schema.Schema<View.Row<typeof view>>` fails to compile when the schema lacks a field of the row or gives a field another type.

`View.key(...)` is now documented. `View.key(a, b, c).eq(View.key(x, y, z))` joins on several fields and lowers to the same key operator as a composite State key.

| Before                                                           | After                                                    |
| ---------------------------------------------------------------- | -------------------------------------------------------- |
| `relation.inputs`                                                | `View.inputs(relation)`                                  |
| `V extends { readonly rowType?: infer Row } ? Row : never`       | `View.Row<V>`                                            |
| `Pick<Relation<unknown>, "expression" \| "inputs" \| "rowType">` | `View.Any`                                               |
| `relation.expression`                                            | Internal, no replacement                                 |
| `import type { Reference } from "@streamsy/views"`               | `import type { TypedExpression } from "@streamsy/views"` |
| `Reference<T>`                                                   | `TypedExpression<T>`                                     |
| `BooleanExpression`                                              | `TypedExpression<boolean>`                               |

```ts
// Before
import { View, type Reference } from "@streamsy/views";
type RowScope = Pick<Reference<typeof Row.Type>, "workspace" | "date">;

// After
import { View, type TypedExpression } from "@streamsy/views";
type RowScope = Pick<TypedExpression<typeof Row.Type>, "workspace" | "date">;
```

See [Join on several fields](https://streamsy.dev/docs/views/relations#join-on-several-fields-with-viewkey) and [Row types and inputs](https://streamsy.dev/docs/views/relations#row-types-and-inputs).

## Clearer `View.circuit` compiler errors and exported signature types

- A view whose row has a field of the wrong type is reported as `"view row does not fit the output collection": { wrongType: "revenue" }`. It was `{ missing: never }`.
- A State param that `params` lacks is reported once, at the view that reads it. `output` no longer also reports it as `not assignable to type 'never'`. A param that only the output State reads, or a generation or routeBy param declared in `params`, is reported at `output` with a message.
- `outputs` passed to `View.circuit` is reported as `not assignable to type "View.circuit takes one output. Use View.circuitOutputs for several outputs"`.
- An empty `views` is a compile error, `"views needs a view for each output collection"`. It compiled and threw `missing-output-view` at load.
- The message comes first in the expected type, so the compiler no longer prints the headline "Two different types with this name exist, but they are unrelated". An unwrapped output is reported only at `output`.
- The `Relation` signatures write `TypedExpression<Row>` and `TypedExpression<boolean>`, so a compiler error such as `Property 'totl' does not exist on type 'TypedExpression<{ ... }>'` names an exported type. The package root now exports `Predicates`, `RelationInputs` and `LocalError`.
