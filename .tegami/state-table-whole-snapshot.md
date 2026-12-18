---
packages:
  "@streamsy/projection": patch
---

## A `StateTable` keeps its rows while its runner reads a snapshot

A compact of a State stream puts a `reset` before its snapshot. A `StateTable` runner that read the snapshot cleared the table at the `reset` and then committed one page for each unit, so other code that read the table between two units saw missing rows. A runner that is behind a compact now gets `OffsetGone` and starts again from `"-1"`, and `table.sync()` clears the rows and reads from `"-1"` in the same transaction. The unit that reads a `reset` now applies the rest of the stream in the same transaction, as `table.sync()` does. The table goes from the old rows to the current rows in one step. This also holds for a `reset` that your application appends.

That transaction is longer when many messages follow the `reset`. Afterwards `table.offset()` can be ahead of the checkpoint of the runner until the runner has read the same messages. No code changes are needed.

Two steps before you use `trim` and `compact` are now in the docs:

- **Browsers on another origin:** add `stream-earliest-offset` to the `exposedHeaders` of your CORS policy before the first trim. Without it, a browser client reports a trimmed stream as deleted. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **Triggers:** let every trigger that reads a frontier stream pass `through` before you compact that stream. A trigger that is behind does not see that a source was removed. See [Trigger streams](https://streamsy.dev/docs/projections/attach#trigger-streams).
