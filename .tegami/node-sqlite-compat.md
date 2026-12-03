---
subject: nodeSqliteCompat in storage
packages:
  "group:streamsy": minor
---

## Move `nodeSqliteCompat` to `@streamsy/storage/deno`

**Breaking change:** `nodeSqliteCompat` moves from `@streamsy/serve/deno` to the new `@streamsy/storage/deno` entry point, beside the storage that opens the database. It behaves as before. `@streamsy/http/deno` exports only the Deno listener, its options and its defaults. The root of `@streamsy/storage` still never loads `node:sqlite`.

| Before                                                                      | After                                                                                                            |
| --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `import { listener, nodeSqliteCompat } from "@streamsy/serve/deno"`         | `import { listener } from "@streamsy/http/deno"` and `import { nodeSqliteCompat } from "@streamsy/storage/deno"` |
| `Deno.nodeSqliteCompat`, for `import * as Deno from "@streamsy/serve/deno"` | `nodeSqliteCompat` from `@streamsy/storage/deno`                                                                 |
