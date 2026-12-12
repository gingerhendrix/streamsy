---
packages:
  "@streamsy/views": patch
---

## The error for a shadowed row field names `View.field`

A row field named like one of the 16 expression operations, such as `in` or `not`, is read with `View.field(row, "in")`, because `row.in` is the operation. Using the operation as the field, as in `row.in.gte(1)`, is still a compile error, and the error now names the fix: `Property 'gte' does not exist on type '(...) & UseViewFieldToRead<"in">'`. Before, it named only the operation's function type.

See [Expressions](https://streamsy.dev/docs/views/expressions).
