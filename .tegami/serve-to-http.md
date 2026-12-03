---
subject: Serve routes in Http
packages:
  "group:streamsy": minor
---

## Move the `Serve` routes and listeners to `@streamsy/http` as `Http`

**Breaking change:** The `Serve` namespace of `@streamsy/serve` merges into `Http` from `@streamsy/http`. Three functions and two option types change their names. `Serve.route` becomes `Http.get`, because `Http.route` beside `Http.routes` would differ by one letter. `Serve.layer` becomes `Http.serve`, after the `HttpRouter.serve` that it wraps with the drain. `Serve.ReadOptions` becomes `Http.ContractReadOptions`, because `Http.ReadOptions` is the options of `Http.read`. The other names keep their names on `Http`.

**Breaking change:** The Bun, Node and Deno listeners move from `@streamsy/serve/bun`, `/node` and `/deno` to `@streamsy/http/bun`, `/node` and `/deno`. `@effect/platform-bun`, `@effect/platform-node` and `@effect/platform-deno` are optional peer dependencies of `@streamsy/http`, as they were of `@streamsy/serve`.

`@streamsy/serve` keeps only the contract: `@streamsy/serve/contract` and `PublicErrorSchema` re-export the same values from `@streamsy/http`. `PublicErrorSchema` is also exported from `@streamsy/http`. The trace span names of the routes change from `Serve.*` to `Http.*`.

| Before                                                 | After                                                 |
| ------------------------------------------------------ | ----------------------------------------------------- |
| `import { Serve } from "@streamsy/serve"`              | `import { Http } from "@streamsy/http"`               |
| `Serve.mount`, `Serve.params`, `Serve.value`           | `Http.mount`, `Http.params`, `Http.value`             |
| `Serve.stream`, `Serve.state`                          | `Http.stream`, `Http.state`                           |
| `Serve.route(path, handler)`                           | `Http.get(path, handler)`                             |
| `Serve.layer(routes, options)`, `Serve.LayerOptions`   | `Http.serve(routes, options)`, `Http.ServeOptions`    |
| `Serve.teardown`                                       | `Http.teardown`                                       |
| `Serve.ReadOptions`                                    | `Http.ContractReadOptions`                            |
| `Serve.ValueOptions`, `Serve.ServeError`               | `Http.ValueOptions`, `Http.ServeError`                |
| `Serve.InvalidParams` and the other five error classes | `Http.InvalidParams` and the other five error classes |
| `import { PublicErrorSchema } from "@streamsy/serve"`  | `import { PublicErrorSchema } from "@streamsy/http"`  |
| `import { listener } from "@streamsy/serve/bun"`       | `import { listener } from "@streamsy/http/bun"`       |
| `bun add @streamsy/serve`                              | `bun add @streamsy/http`                              |
