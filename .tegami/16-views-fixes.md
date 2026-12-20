---
subject: Views fixes and TypeScript 6 declaration support
packages:
  "@streamsy/views": patch
---

## Live readers, migration errors, shadowed fields, and TypeScript 6

- **`View.live` `caughtUp` fails with `HistoryUnavailable` when an input is lost:** Before, when an input of a `View.live` reader was removed before reaching startup tails, the follower ended and `caughtUp` interrupted its caller. It now fails with `ProjectionFault` (`phase: "load"`, reason `HistoryUnavailable`), matching `Projection.caughtUp` for an ended binding. Waits started after the reader ended fail the same way. `snapshots` still ends without error, and closing the reader's scope still interrupts an external `caughtUp` waiter.
- **Missing operator tables name `View.migrate`:** On SQLite, Postgres, and MySQL, a `View.circuit` unit whose operator tables were never created previously failed with a `StorageFault` saying only `"Cannot update circuit state"`. The message now states that the operator tables do not exist and to run `View.migrate` at host startup. The fault type, reason, `operation`, and `isRetryable` are unchanged.
- **Shadowed row field errors name `View.field`:** Using an expression operation name (such as `row.in.gte(1)`) when a row has a field with one of the 16 operation names remains a compile error. The type error now hints `UseViewFieldToRead<"in">` to point to `View.field(row, "in")`. See [Expressions](https://streamsy.dev/docs/views/expressions).
- **Declarations type-check under TypeScript 6 with `skipLibCheck: false`:** TypeScript 6 projects importing `@streamsy/views` with `skipLibCheck: false` previously hit `TS2456` and `TS2315` on `RelationExpression` in `dist/index.d.ts`. The recursive type now goes through interfaces so TypeScript 6 accepts it. Public row types such as `View.Row` are unchanged.
