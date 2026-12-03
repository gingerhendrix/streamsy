# Postgres CDC in a Cloudflare Durable Object

This Worker runs `@streamsy/postgres-cdc` in one SQLite-backed Durable Object. `CdcHost` from `@streamsy/postgres-cdc/cloudflare` hosts the connector: it keeps a start flag in the object's storage, runs a watchdog `Wakeup` that `Wakeups` from `@streamsy/cloudflare` schedules on the object's alarm, resumes the connector in each new instance of the object, and can drop the replication slot on stop. The connector replicates two Postgres tables into one State stream in the object's `DurableObjectStorage`.

The docs page [Run in a Durable Object](https://streamsy.dev/docs/postgres-cdc/durable-object) explains the host, its status report, deploys, cost and limits. A CI test runs this Worker in local workerd against Postgres (`packages/postgres-cdc/test/workerd/host.test.ts`).

| File             | What it does                                                                                              |
| ---------------- | --------------------------------------------------------------------------------------------------------- |
| `src/cdc.ts`     | The output declaration `AppDb`, the connector options, and `rows`, which materializes the output stream   |
| `src/worker.ts`  | The Worker and `CdcObject`. It checks the bearer token and routes requests to the host                    |
| `wrangler.jsonc` | The Worker config: `nodejs_compat`, and the SQLite-backed Durable Object class `CdcObject` bound as `CDC` |

## Routes

Every request needs `authorization: Bearer <CDC_TOKEN>`. Without `CDC_TOKEN` the Worker refuses every request with 503.

| Route                    | What it does                                                                                                |
| ------------------------ | ----------------------------------------------------------------------------------------------------------- |
| `POST /start`            | Sets the start flag, arms the watchdog and starts the connector. Restarts a connector in state `failed`     |
| `GET /status`            | The host's report: state, generation, LSN, last failure, instance and watchdog deadline. It reads no stream |
| `GET /rows`              | The replicated rows of each table. It reads the whole output stream, so use it for checks only              |
| `POST /stop`             | Clears the flag and the watchdog and closes the connector. Keeps the slot                                   |
| `POST /stop?drop-slot=1` | Also drops the replication slot. The next start takes a new snapshot                                        |

## Configuration

| Name           | Kind   | Default            | Meaning                                                                            |
| -------------- | ------ | ------------------ | ---------------------------------------------------------------------------------- |
| `CDC_URL`      | Secret | Required           | The Postgres connection string. The role needs `LOGIN`, `REPLICATION` and `SELECT` |
| `CDC_TOKEN`    | Secret | Required           | The bearer token that every request must send                                      |
| `CDC_SLOT`     | Var    | `app_changes_slot` | The replication slot. Give each deployment its own                                 |
| `CDC_ALARM_MS` | Var    | `60000`            | The time between watchdog runs                                                     |
| `CDC_VERSION`  | Var    | None               | A label for the deployed code. `/status` returns it as `instance.version`          |

The connector creates its slot with `failover: true`, which needs Postgres 17 or later. PlanetScale Postgres requires failover slots.

## Database

The connector reads the publication `app_changes`. The table owner creates the tables and the publication:

```sql
CREATE TABLE public.app_projects (id int PRIMARY KEY, name text NOT NULL);
CREATE TABLE public.app_tasks (id int PRIMARY KEY, project_id int NOT NULL, title text NOT NULL);
CREATE PUBLICATION app_changes FOR TABLE public.app_projects, public.app_tasks;
```

[Set up Postgres](https://streamsy.dev/docs/postgres-cdc/setup) lists the server settings and the role's privileges.

## Run locally

Start the compose service `postgres-logical` from the repository root, which runs Postgres 17 with `wal_level=logical` on port 54339, and create the tables above in it:

```bash
docker compose up -d --wait postgres-logical
```

Put the secrets in `.dev.vars` in this directory. Git ignores it.

```text
CDC_URL="postgres://streamsy:streamsy@127.0.0.1:54339/streamsy"
CDC_TOKEN="<a long random string>"
```

Then build the packages from the repository root with `bun run build`, and start the Worker in local workerd:

```bash
bun run dev
curl -X POST -H "authorization: Bearer $CDC_TOKEN" localhost:8787/start
curl -H "authorization: Bearer $CDC_TOKEN" localhost:8787/status
curl -H "authorization: Bearer $CDC_TOKEN" localhost:8787/rows
```

## Deploy

Set the secrets first, so the Worker never runs without a token, then deploy:

```bash
bunx wrangler secret put CDC_TOKEN
bunx wrangler secret put CDC_URL
bun run deploy
```

For a managed Postgres, use `sslmode=verify-full` in `CDC_URL` and leave out `sslrootcert=system`, because `pg` reads `sslrootcert` as a file path. The docs page has the [PlanetScale settings](https://streamsy.dev/docs/postgres-cdc/durable-object#planetscale-postgres).

## Stop and drop the slot

A replication slot makes Postgres keep WAL until the connector acknowledges it. `POST /stop` keeps the slot, so a later start resumes with no new snapshot, and Postgres keeps WAL while the connector is stopped. Before you delete the Worker or leave it stopped for long, drop the slot:

```bash
curl -X POST -H "authorization: Bearer $CDC_TOKEN" 'localhost:8787/stop?drop-slot=1'
```

It returns `{"slot":"dropped"}`, or `{"slot":"absent"}` when Postgres has no slot with that name.
