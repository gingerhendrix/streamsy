---
subject: Remove @streamsy/serve
packages:
  "group:streamsy": minor
---

## Remove `@streamsy/serve`

**Breaking change:** `@streamsy/serve` is removed. 0.17.0 is its last release, and it will be deprecated on npm. Its exports moved to `@streamsy/http`, `@streamsy/cloudflare` and `@streamsy/alchemy` earlier in this release, and its contract protocol is deleted. Remove `@streamsy/serve` from your `package.json` and install the packages that replace the imports you use. The codemod `scripts/codemods/0.18-http.ts` rewrites the HTTP imports, and drops the dependency once nothing in a folder imports it. It does not change the Cloudflare and Alchemy imports. The [upgrade guide](https://streamsy.dev/docs/upgrading#017-to-018) lists every change from 0.17 to 0.18 in one place.

| Before                                           | After                                                                                     |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| `import { Serve } from "@streamsy/serve"`        | `import { Http } from "@streamsy/http"`. See "Move the `Serve` routes and listeners"      |
| `@streamsy/serve/bun`, `/node`, `/deno`          | `@streamsy/http/bun`, `/node`, `/deno`. `nodeSqliteCompat` from `@streamsy/storage/deno`  |
| `@streamsy/serve/cloudflare`                     | `@streamsy/cloudflare`                                                                    |
| `@streamsy/serve/alchemy`                        | `@streamsy/alchemy/cloudflare`, and the host exports from `@streamsy/cloudflare/portable` |
| `@streamsy/serve/contract`, `PublicErrorSchema`  | Deleted. See "Delete the contract protocol"                                               |
| `"@streamsy/serve": "^0.17.0"` in `dependencies` | `"@streamsy/http"`, `"@streamsy/cloudflare"` or `"@streamsy/alchemy"` at `^0.18.0`        |
