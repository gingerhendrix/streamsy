---
packages:
  "group:streamsy": minor
---

## Read a relation's inputs and row type through `View`

**Breaking change:** `Relation` and `RoutedView` no longer have the `rowType`, `expression` and `inputs` properties. They are behind a symbol that the package does not export. Read the input map with `View.inputs(relation)` and name the row type with `View.Row<typeof relation>`. `View.Any` is the type of any relation or routed view, for code that took `Pick<Relation<unknown>, "expression" | "inputs" | "rowType">`. The plan expression has no public replacement. Stored plan hashes do not change.

**Breaking change:** The package no longer exports the `Reference<T>` and `BooleanExpression` aliases. Use `TypedExpression<T>` and `TypedExpression<boolean>`, which they were equal to.

`View.Row` lets a hand-written output schema check itself against the view that fills it: `Schema.Struct({ ... }) satisfies Schema.Schema<View.Row<typeof view>>` fails to compile when the schema lacks a field of the row or gives a field another type.

`View.key(...)` is now documented. `View.key(a, b, c).eq(View.key(x, y, z))` joins on several fields, as StreamOS does, and lowers to the same key operator as a composite State key.

| Before                                                           | After                                                    |
| ---------------------------------------------------------------- | -------------------------------------------------------- |
| `relation.inputs`                                                | `View.inputs(relation)`                                  |
| `V extends { readonly rowType?: infer Row } ? Row : never`       | `View.Row<V>`                                            |
| `Pick<Relation<unknown>, "expression" \| "inputs" \| "rowType">` | `View.Any`                                               |
| `relation.expression`                                            | Internal, no replacement                                 |
| `import type { Reference } from "@streamsy/views"`               | `import type { TypedExpression } from "@streamsy/views"` |
| `Reference<T>`                                                   | `TypedExpression<T>`                                     |
| `BooleanExpression`                                              | `TypedExpression<boolean>`                               |

StreamOS imports `type Reference` in `streams-server/src/day/circuit.ts`. Its migration is one import and two uses:

```ts
// Before
import { View, type Reference } from "@streamsy/views";
type DayScope = Pick<Reference<typeof DayStreamRow.Type>, "workspace" | "date">;

// After
import { View, type TypedExpression } from "@streamsy/views";
type DayScope = Pick<TypedExpression<typeof DayStreamRow.Type>, "workspace" | "date">;
```

See [Join on several fields](https://streamsy.dev/docs/views/relations#join-on-several-fields-with-viewkey) and [Row types and inputs](https://streamsy.dev/docs/views/relations#row-types-and-inputs).
