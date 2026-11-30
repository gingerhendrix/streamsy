# @streamsy/sync

**Experimental.** Optimistic sync engine over Streamsy Durable State streams and local views. Follows State streams, replays pending mutations until server confirmation, and includes an Effect UI adapter (`@streamsy/sync/effect-ui`).

```sh
bun add @streamsy/sync @streamsy/core @streamsy/views effect
# Only for @streamsy/sync/effect-ui. Effect UI is not on npm yet.
bun add https://pkg.pr.new/Effect-TS/ui/@effect/ui@ce02e79
```

The engine (`@streamsy/sync`) and `@streamsy/sync/testing` do not need `@effect/ui`. It is an optional peer dependency, used only by `@streamsy/sync/effect-ui` and `@streamsy/sync/effect-ui/testing`. The adapter is tested against the `@effect/ui` snapshot at commit `ce02e79`.

## Documentation

- [Effect UI guide](https://streamsy.dev/docs/sync/effect-ui)
- [Headless sync engine](https://streamsy.dev/docs/sync/engine)
- [API reference](https://streamsy.dev/docs/reference/sync)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
