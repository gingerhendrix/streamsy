# @streamsy/sync

**Experimental.** Optimistic sync engine over Streamsy Durable State streams and local views. Follows State streams, replays pending mutations until server confirmation, and includes an Effect UI adapter (`@streamsy/sync/effect-ui`).

```sh
bun add @streamsy/sync @streamsy/core @streamsy/views effect
```

`@streamsy/sync/effect-ui` and `@streamsy/sync/effect-ui/testing` import Effect UI from `effect/ui`, which ships in `effect` 4.2 and later. The engine (`@streamsy/sync`) and `@streamsy/sync/testing` do not import it.

## Documentation

- [Effect UI guide](https://streamsy.dev/docs/sync/effect-ui)
- [Headless sync engine](https://streamsy.dev/docs/sync/engine)
- [API reference](https://streamsy.dev/docs/reference/sync)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
