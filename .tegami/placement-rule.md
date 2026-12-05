---
packages:
  "group:streamsy": minor
---

## `rule` is now `Placement.rule`

**Breaking change:** the bare `rule` export of `@streamsy/cloudflare` and `@streamsy/cloudflare/portable` moves onto the `Placement` object, beside the `byRoute` that takes its result. There is no alias.

```ts
// 0.18.0
import { Placement, rule } from "@streamsy/cloudflare";

const placement = Placement.byRoute([rule({ stream: Files, owner: ({ folderId }) => folderId })]);

// Now
import { Placement } from "@streamsy/cloudflare";

const placement = Placement.byRoute([
  Placement.rule({ stream: Files, owner: ({ folderId }) => folderId }),
]);
```

The rule's typing does not change. See [`Cloudflare.Placement`](https://streamsy.dev/docs/reference/cloudflare#cloudflareplacement).
