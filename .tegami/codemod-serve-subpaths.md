---
packages:
  "@streamsy/http": patch
---

## The 0.18 codemod keeps `@streamsy/serve` while a subpath is imported

`scripts/codemods/0.18-http.ts` now keeps `@streamsy/serve` in `package.json` while any file in that folder still imports one of its subpaths, such as `@streamsy/serve/cloudflare` or `@streamsy/serve/alchemy`. Before, it counted only `@streamsy/serve` and `@streamsy/serve/contract`, so it removed the dependency from a project that still needed it.
