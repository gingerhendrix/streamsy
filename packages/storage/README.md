# @streamsy/storage

SQL storage for `@streamsy/core`, built on Effect SQL. Includes entries for Bun SQLite (`@streamsy/storage/bun`), Cloudflare Durable Object SQLite (`@streamsy/storage/durable-object`), and a driver-free root (`@streamsy/storage`) that builds your own SQLite, Postgres, or MySQL client, such as `SqlStorage.layer(group, { client: PgClient.make({ url }) })`.

```sh
bun add @streamsy/storage @streamsy/core effect
```

Each entry needs its SQL driver. The two driver entries load optional peer packages:

| Entry                              | Install as well                                  |
| ---------------------------------- | ------------------------------------------------ |
| `@streamsy/storage/bun`            | `@effect/sql-sqlite-bun`, `@effect/platform-bun` |
| `@streamsy/storage/durable-object` | `@effect/sql-sqlite-do`                          |
| `@streamsy/storage`                | The Effect SQL driver that you pass as `client`  |

On Deno, `@streamsy/storage/deno` exports `nodeSqliteCompat`. Run it before you open a `@effect/sql-sqlite-node` client, because Deno's `node:sqlite` lacks `enableLoadExtension`.

## Documentation

- [Storage guide](https://streamsy.dev/docs/storage)
- [API reference](https://streamsy.dev/docs/reference/storage/sql-storage)
- [Streamsy docs](https://streamsy.dev)

## License

MIT
