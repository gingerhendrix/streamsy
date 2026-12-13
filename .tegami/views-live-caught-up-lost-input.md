---
packages:
  "@streamsy/views": patch
---

## `caughtUp` fails with `HistoryUnavailable` when a live reader loses an input

When an input of a `View.live` reader was removed before the reader reached its startup tails, the follower ended and `caughtUp` interrupted its caller. It now fails with `ProjectionFault` (`phase: "load"`, reason `HistoryUnavailable`), as `Projection.caughtUp` does for an ended binding. A wait that starts after the reader ended fails the same way. `snapshots` still ends without a failure in this case. Closing the reader's own scope still interrupts a `caughtUp` waiter outside that scope.
