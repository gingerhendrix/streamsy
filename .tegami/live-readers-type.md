---
packages:
  "@streamsy/views": minor
---

## Export the `LiveReaders` type

`@streamsy/views` exports `LiveReaders<C, V>`, the type of the declaration that `View.live` returns. Use it to annotate a function or service field that holds the declaration and calls `open`.

```ts
import type { LiveReaders } from "@streamsy/views";
```

See [`View.live`](https://streamsy.dev/docs/reference/views#viewlive).
