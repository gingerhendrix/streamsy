# @streamsy/serve

Deprecated. The routes, the server runner and the Bun, Node and Deno listeners moved to [`@streamsy/http`](https://www.npmjs.com/package/@streamsy/http). `Http.mount` is now `Http.mount`, `Http.get` is `Http.get`, `Http.serve` is `Http.serve` and `Http.teardown` is `Http.teardown`.

```sh
bun add @streamsy/http @streamsy/core effect
```

This package keeps only the contract re-exports, `@streamsy/serve/contract` and `PublicErrorSchema`, until the contract is deleted.

## License

MIT
