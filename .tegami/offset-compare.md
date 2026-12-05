---
packages:
  "group:streamsy": minor
---

## `Offset.compare`, `Offset.is` and a core `InputOffset`

**Breaking change:** the offset helpers move onto `Offset`, and the `Offset | "-1"` union has one name in `@streamsy/core`. There are no aliases, so each old name is a compile error with one fix.

| 0.18.0                                                    | Now                                                 |
| --------------------------------------------------------- | --------------------------------------------------- |
| `import { compare } from "@streamsy/core"`                | `Offset.compare`                                    |
| `Schema.is(Offset)`                                       | `Offset.is` (the schema check still works)          |
| `import type { InputOffset } from "@streamsy/projection"` | `import type { InputOffset } from "@streamsy/core"` |
| `Sync.ReplicaOffset` from `@streamsy/sync`                | `InputOffset` from `@streamsy/core`                 |

```ts
// 0.18.0
import { compare, type Offset } from "@streamsy/core";
import type { InputOffset } from "@streamsy/projection";

const reached = (applied: InputOffset, awaited: Offset) =>
  applied !== "-1" && compare(applied, awaited) >= 0;

// Now
import { type InputOffset, Offset } from "@streamsy/core";

const reached = (applied: InputOffset, awaited: Offset) =>
  applied !== "-1" && Offset.compare(applied, awaited) >= 0;
```

`Offset` is still the same branded schema, so `Schema.decodeUnknownEffect(Offset)`, `Offset.make` and its use inside other schemas do not change. `InputOffset` is also a schema: it decodes `"-1"` or any `Offset`. `ZERO_OFFSET` keeps its name.

See [Ids and offsets](https://streamsy.dev/docs/reference/core/ids-and-offsets#offsetcompare).
