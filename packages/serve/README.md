# @streamsy/serve

Deprecated, and empty. The routes, the server runner and the Bun, Node and Deno listeners moved to [`@streamsy/http`](https://www.npmjs.com/package/@streamsy/http), on its `Http` namespace: `mount`, `get` (was `route`), `read` (was `stream` and `state`), `params`, `value`, `serve` (was `layer`) and `teardown`.

```sh
bun add @streamsy/http @streamsy/core effect
```

The contract protocol, `@streamsy/serve/contract` and `PublicErrorSchema` are deleted. To tell clients that a route's meaning changed, put a version in its URL.

## License

MIT
