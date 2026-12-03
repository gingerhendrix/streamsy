---
packages:
  "group:streamsy": minor
---

## Rename `Projection.read` to `Projection.saved`

**Breaking change:** `Projection.read` is now `Projection.saved`, with no alias. Its span is `Projection.saved`. It still returns the `state` and `offsets` of the last saved checkpoint.

The new name says what it reads. Before the first run it returns the declared initial state and the start of each input. It does not move until a runner commits a unit. To fold the inputs' tail now, use `Projection.current`.

| Before                      | After                        |
| --------------------------- | ---------------------------- |
| `Projection.read(bound)`    | `Projection.saved(bound)`    |
| Span name `Projection.read` | Span name `Projection.saved` |

```ts
// Before
const { state } = yield * Projection.read(total);

// After
const { state } = yield * Projection.saved(total);
```
