# @streamsy/postgres-cdc

Postgres logical replication into a Streamsy Durable State stream. Copies a Postgres publication at one exported snapshot, then appends each committed transaction as `upsert` and `delete` changes configured directly from your `Streamsy.state` declaration.

```sh
bun add @streamsy/postgres-cdc @streamsy/core @effect/sql-pg effect
```

## Documentation

- [Postgres CDC guide](https://streamsy.dev/docs/postgres-cdc)
- [API reference](https://streamsy.dev/docs/reference/postgres-cdc)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
