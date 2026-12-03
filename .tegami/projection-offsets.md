---
packages:
  "group:streamsy": minor
---

## Projection offsets carry the opaque `Offset` type

**Breaking change (types):** Projection positions are typed with core's opaque `Offset` instead of `string`. An input that a binding has not read yet is at `"-1"`, the protocol's read start, instead of the Streamsy zero offset. The new type `InputOffset` from `@streamsy/projection` is `Offset | "-1"`.

Projections now work against any Durable Streams server. They no longer check offsets against the Streamsy offset format, and they no longer start a read at the Streamsy zero offset.

| Before                                                                      | After                                                          |
| --------------------------------------------------------------------------- | -------------------------------------------------------------- |
| `Offsets<Inputs>` (`Snapshot.offsets`, `Progress.offsets`) maps to `string` | Maps to `InputOffset`                                          |
| `Slice.from` and `Slice.nextOffset` are `string`                            | `InputOffset`                                                  |
| `Slice.offsets` and `Entry.offset` are `string`                             | `Offset`                                                       |
| `unit.ranges` `from` and `nextOffset` are `string`                          | `InputOffset`                                                  |
| `InputLag.committed` is `Offset`                                            | `InputOffset`                                                  |
| `registry.awaitOffset(binding, input, offset)` takes a `string`             | Takes an `InputOffset`. `"-1"` is reached at once              |
| StateTable `get`, `getMany`, `list` and `offset` return a `string` offset   | Return an `InputOffset`. A table with no rows yet is at `"-1"` |
| `View.live` snapshot `offsets` are `Offset`                                 | `InputOffset`. An input that no unit has read is at `"-1"`     |
| `Projection.saved` before the first unit gives the zero offset              | Gives `"-1"`                                                   |

```ts
// 0.17
Projection.decide(folderView.at({ folderId }), {
  input: "files",
  decide: ({ state, offsets }) =>
    Effect.succeed({
      value: state,
      items: DurableState.changes(Files, changes, { offset: Offset.make(offsets.files) }),
    }),
});

// 0.18
Projection.decide(folderView.at({ folderId }), {
  input: "files",
  decide: ({ state, offsets }) =>
    Effect.succeed({
      value: state,
      items: DurableState.changes(Files, changes, { offset: offsets.files }),
    }),
});
```

Drop `Offset.make` around projection offsets: they are typed already, and an option that takes a start offset accepts `"-1"` as well as an `Offset`. Code that compares a projection offset with `ZERO_OFFSET` to detect the start should compare with `"-1"`. Do not order `"-1"` against an offset with `compare`. A plain `string` no longer type-checks where a projection offset goes. Offsets are opaque, so compare them and do not parse them.

An empty input still makes an empty pass. It commits nothing, so the input stays at `"-1"` until a unit commits. That unit saves the input's real offset with the others, and it gives the input no range in `unit.ranges` and no frontier row. `Projection.lag` and `Projection.caughtUp` read an input at `"-1"` once from the start to tell whether it is empty.

Stored records do not change. Checkpoints, pinned units, producer positions and StateTable heads keep their offsets as strings and decode them at load. A 0.17 record that holds the zero offset loads and resumes from it. A record that 0.18 saves can hold `"-1"`, which 0.17 cannot load, so do not roll back once a binding has run on 0.18.
