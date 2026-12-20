---
subject: Upgrade checklist for 0.21
packages:
  "group:streamsy": minor
---

## Actions to take before and during an upgrade to 0.21

Take these steps in order before you upgrade hosts or run your first `trim` or `compact`.

- **Back up SQL databases before starting 0.21.** The first open automatically upgrades the storage schema to version 4 on SQLite (Bun, Node, Deno, and Durable Objects) and Postgres, and version 5 on MySQL, even if you never trim or compact. Older Streamsy versions refuse to open the upgraded database with a non-retryable `StorageFault` (`operation: "migration.open"`), so rolling back requires a backup. Stop older processes against the database first. See [SQL storage migrations](https://streamsy.dev/docs/reference/storage/sql-storage#sqlstoragelayer).
- **Upgrade servers before clients that send `"-1"` for appends or forks.** A server on 0.20 or older answers `Stream-Expected-Offset: -1` and `Stream-Fork-Offset: -1` with 400. Trigger cursors also start and rescan at `"-1"`, which older versions cannot read. See [Conditional writes](https://streamsy.dev/docs/streams/write#conditional-writes) and [Fork](https://streamsy.dev/docs/streams/create#fork).
- **Update every client before the first trim or compact.** Any client that reads a stream after a `trim` or a `compact` (including a State stream `compact`) must understand `OffsetGone` and the `stream-earliest-offset` header. A 0.20 client reports HTTP `410` as `StreamGone`, as if the stream were deleted. Update `@streamsy/sync` clients and `StateTable` hosts to 0.21 so they restart from `"-1"` automatically. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Expose `stream-earliest-offset` in browser CORS policies.** If a browser on another origin reads your streams, add `stream-earliest-offset` to `exposedHeaders` before the first trim or compact. Without it, the browser hides the header and even a 0.21 client reports a trimmed stream as deleted. See [Browsers and CORS](https://streamsy.dev/docs/servers/http#browsers-and-cors).
- **Let triggers pass `through` before compacting their frontier stream.** A trigger keeps no rows and skips `reset`. If a trigger is behind `through` when its frontier stream is compacted, it misses deletes of removed sources and does not schedule the run that clears their outputs. See [Trigger streams](https://streamsy.dev/docs/projections/attach#trigger-streams).
- **Stay within Durable Object compact limits.** On Cloudflare Durable Objects, compact in steps of about 100,000 messages and keep a stream under about 300,000 live rows. See [Before the first compact in production](https://streamsy.dev/docs/streams/compact#before-the-first-compact-in-production).
- **Let pinned projection units settle on 0.20.1.** A pin that 0.20.1 saved does not keep the slice of an input with no new items, so a retry on 0.21 can see `upToDate: false` where the first attempt saw `true`. Stop intake and let each binding finish its pinned unit before you upgrade.
- **Replace `ZERO_OFFSET` imports with `"-1"`.** `@streamsy/core` no longer exports `ZERO_OFFSET`. Pass `"-1"` (typed as `InputOffset`) for initial reads, first-append expectations, empty forks, and initial cursors. See [IDs and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets#inputoffset).
