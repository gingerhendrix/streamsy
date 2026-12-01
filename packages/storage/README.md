# @streamsy/storage

SQL storage for `@streamsy/core`, built on Effect SQL. Includes entries for Bun SQLite (`@streamsy/storage/bun`), Cloudflare Durable Object SQLite (`@streamsy/storage/durable-object`), and a driver-free root (`@streamsy/storage`) that builds your own SQLite, Postgres, or MySQL client, such as `SqlStorage.layer(group, { client: PgClient.make({ url }) })`.

```sh
bun add @streamsy/storage @streamsy/core effect
```

## Documentation

- [Storage guide](https://streamsy.dev/docs/storage)
- [API reference](https://streamsy.dev/docs/reference/storage/sql-storage)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
