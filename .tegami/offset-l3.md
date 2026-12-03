---
packages:
  "group:streamsy": minor
---

## Sync positions carry the opaque `Offset` type, and an empty stream catches up on any server

**Breaking change (types):** Sync replica positions are typed with core's opaque `Offset` instead of `string`. A replica that has not read its stream is at `"-1"`. The new type `ReplicaOffset` from `@streamsy/sync` is `Offset | "-1"`, the same union as projection's `InputOffset`.

| Before                                                      | After                         |
| ----------------------------------------------------------- | ----------------------------- |
| `StreamStatus.offset` (`engine.status`) is `string`         | `ReplicaOffset`               |
| `Commit.offsets` (`engine.commits`) maps to `string`        | Maps to `ReplicaOffset`       |
| The effect-ui `Status` query decodes `offset` as any string | Decodes `"-1"` or an `Offset` |

Code that reads these fields keeps working, because `ReplicaOffset` is a subtype of `string`. Code that builds a `StreamStatus` or a `Commit`, such as a test fake, needs `Offset.make(...)` or `"-1"`. Offsets are opaque, so compare them with `compare` and do not parse them. Do not order `"-1"` against an offset with `compare`.

**Behaviour change:** A replica of an empty stream now becomes caught up on any Durable Streams server. Sync used to mark an empty replica ready only when `head` returned the Streamsy zero offset, so against a server with another offset format the replica stayed `caughtUp: false`, and `settled` waited, until a message arrived. Sync now marks the replica caught up from its first catch-up read, when that read returns no messages and is up to date, at the read's `nextOffset`. It sends no extra request. Against a Streamsy server, an empty replica now becomes caught up after that read instead of after `head`.

The `@streamsy/http/adapter` live frame types carry offsets too: `openFrame` and `SseControlData.streamNextOffset` take an `Offset`, and `LiveBatch.nextOffset` and `LiveControlFrame.streamNextOffset` are a `StartOffset`. The Cloudflare live socket fails a catch-up read that has no `stream-next-offset` header instead of reading on at the empty offset. Its stored socket state does not change, so sockets that 0.17 accepted keep their position across a deploy.
