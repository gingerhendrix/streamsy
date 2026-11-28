/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within its own runtime. */
/* oxlint-disable effecttsgo/node-builtin-import -- Scratch directories for the Bun SQLite fixture. */
/* oxlint-disable effecttsgo/prefer-schema-over-json -- Failure messages print the status as JSON. */
/* oxlint-disable effecttsgo/global-console -- The test prints the measured HTTP conflict message. */
/* oxlint-disable effecttsgo/global-date -- Checks that commit timestamps are ISO strings. */
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { Client } from "pg";
import { BunHttpServer } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { DurableState, MemoryStorage, StreamAddress, Streamsy } from "@streamsy/core";
import { routes, Streams, StreamsReader } from "@streamsy/core/protocol";
import { RemoteStreams } from "@streamsy/core/remote";
import { Serve } from "@streamsy/serve";
import { BunStorage } from "@streamsy/storage/bun";
import {
  Array,
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Order,
  Redacted,
  Schema,
  Stream,
  String,
} from "effect";
import { FetchHttpClient, HttpServer } from "effect/http";
import { PostgresCdc } from "../../src/index.ts";
import { adminLayer, PgAdmin } from "../../src/admin.ts";
import { consume } from "../../src/consume.ts";
import { resolve, type Resolved } from "../../src/options.ts";
import { CdcOutput, outputLayer, Slots } from "../../src/output.ts";
import { encodePosition } from "../../src/position.ts";
import {
  begin,
  commit,
  projects,
  relation,
  resolved as fixtureResolved,
  TestDb,
} from "../support/fixtures.ts";
import {
  assertLogicalUrl,
  logicalUrl,
  repoRoot,
  restartEnabled,
  scratch,
} from "../support/postgres.ts";

const url = logicalUrl;

const publication = "slice1_publication";

const slot = "slice1_slot";

const Item = Schema.Struct({ id: Schema.Int, name: Schema.NullOr(Schema.String) });

type Item = typeof Item.Type;

class Slice1 extends Streamsy.state<Slice1>()("PostgresCdcTest/Slice1", "pg/slice1", {
  params: {},
  collections: { projects: { schema: Item, key: "id" }, labels: { schema: Item, key: "id" } },
}) {}

const streams = Streamsy.group(Slice1, Slots);

const Pair = Schema.Struct({ a: Schema.Int, b: Schema.Int });

class Composite extends Streamsy.state<Composite>()("PostgresCdcTest/Composite", "pg/composite", {
  params: {},
  collections: { slice1_composite: { schema: Pair, key: "a" } },
}) {}

class OnlyProjects extends Streamsy.state<OnlyProjects>()("PostgresCdcTest/Projects", "pg/only", {
  params: {},
  collections: { projects: { schema: Item, key: "id" } },
}) {}

const options = {
  url: Redacted.make(url ?? ""),
  publication,
  slot,
  pageSize: 1,
  output: Slice1.at({}),
};

const rawAddress = StreamAddress.json(Slice1.at({}).id, { schema: Schema.Json });

const integration = describe.skipIf(!url);

const start = (filename: string) =>
  ManagedRuntime.make(
    PostgresCdc.layer(options).pipe(
      Layer.provideMerge(BunStorage.layer(streams, { client: { filename } })),
    ),
  );

/** The output stream's decoded items. */
const collect = Effect.gen(function* () {
  return (yield* (yield* Slice1).collect({})).items;
});

/** The output stream's items as stored JSON. */
const collectRaw = Effect.gen(function* () {
  const db = yield* Slice1;

  return (yield* Streams.collect(rawAddress).pipe(Effect.provideService(StreamsReader, db.wire)))
    .items;
});

integration("real Postgres snapshot, live changes, persistent restart and reconnect", () => {
  let sql = new Client({ connectionString: url });
  let directory: string;
  let runtime: ReturnType<typeof start> | undefined;

  const ready = (current: ReturnType<typeof start>) =>
    current.runPromise(
      Effect.gen(function* () {
        const cdc = yield* PostgresCdc.Service;

        const status = yield* cdc.changes.pipe(
          Stream.filter((value) => value.state === "streaming" || value.state === "failed"),
          Stream.runHead,
        );

        if (Option.isNone(status) || status.value.state === "failed")
          throw new Error(JSON.stringify(status));
      }).pipe(Effect.timeout("20 seconds")),
    );

  const waitForCount = (current: ReturnType<typeof start>, count: number) =>
    current.runPromise(
      Effect.gen(function* () {
        const db = yield* Slice1;

        yield* db.follow({}).pipe(Streams.items, Stream.take(count), Stream.runDrain);
      }).pipe(Effect.timeout("20 seconds")),
    );

  const compareDatabase = async (current: ReturnType<typeof start>) => {
    const items = await current.runPromise(collect);
    const state = DurableState.materialize(DurableState.materialized(Slice1.at({})), items);

    for (const name of ["projects", "labels"] as const) {
      const database = (await sql.query(`SELECT * FROM ${name} ORDER BY id`)).rows;
      expect(
        Array.sort(
          Array.fromIterable(state.rows[name]?.values() ?? []),
          Order.mapInput(Order.Number, (row: Item) => row.id),
        ),
      ).toEqual(database);
    }

    return items;
  };

  beforeAll(async () => {
    assertLogicalUrl(new URL(url ?? ""));
    await mkdir(scratch, { recursive: true });
    directory = await mkdtemp(join(scratch, "sqlite-"));
    sql.on("error", () => {});
    await sql.connect();
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query("DROP TABLE IF EXISTS projects, labels");
    await sql.query(
      "CREATE TABLE projects (id int primary key, name text); CREATE TABLE labels (id int primary key, name text); ALTER TABLE labels REPLICA IDENTITY FULL",
    );
    await sql.query(
      "INSERT INTO projects VALUES (1, 'seed project'), (2, 'seed project two'); INSERT INTO labels VALUES (1, 'seed label')",
    );
    await sql.query(`CREATE PUBLICATION ${publication} FOR TABLE projects, labels`);
  });
  afterAll(async () => {
    await runtime?.dispose();
    await sql.query(
      `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slot}'`,
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query("DROP TABLE IF EXISTS projects, labels");
    await sql.end();

    if (directory) await rm(directory, { recursive: true, force: true });
  });
  it("unsupported primary keys and filtered publications fail before snapshotting", async () => {
    await sql.query(
      "CREATE TABLE slice1_composite (a int, b int, PRIMARY KEY (a, b)); CREATE PUBLICATION slice1_key_check FOR TABLE slice1_composite; CREATE PUBLICATION slice1_filtered FOR TABLE projects WHERE (id > 0)",
    );

    try {
      const inspectError = (resolved: Resolved) =>
        Effect.runPromise(
          Effect.gen(function* () {
            return yield* (yield* PgAdmin).inspect.pipe(Effect.flip);
          }).pipe(
            Effect.provide(
              adminLayer(resolved).pipe(Layer.provide(PgClient.layer({ url: options.url }))),
            ),
          ),
        );

      expect(
        await inspectError(
          resolve({
            url: options.url,
            slot,
            publication: "slice1_key_check",
            output: Composite.at({}),
          }),
        ),
      ).toMatchObject({
        _tag: "UnsupportedKey",
      });
      expect(
        await inspectError(
          resolve({
            url: options.url,
            slot,
            publication: "slice1_filtered",
            output: OnlyProjects.at({}),
          }),
        ),
      ).toMatchObject({
        _tag: "PublicationMismatch",
      });
    } finally {
      await sql.query(
        "DROP PUBLICATION slice1_key_check, slice1_filtered; DROP TABLE slice1_composite",
      );
    }
  });

  it("consistent snapshot brackets, live transactions, restart once, then Postgres reconnect", async () => {
    const filename = join(directory, "state.sqlite");
    runtime = start(filename);
    await ready(runtime);
    const snapshot = await compareDatabase(runtime);
    expect(snapshot).toHaveLength(5);
    expect(snapshot[0]).toMatchObject({ headers: { control: "snapshot-start" } });
    expect(snapshot[4]).toMatchObject({ headers: { control: "snapshot-end" } });
    const expected: { operation: string; txid: string }[] = [];

    for (const name of ["projects", "labels"]) {
      for (const [operation, statement] of [
        ["upsert", `INSERT INTO ${name} VALUES (3, 'live')`],
        ["upsert", `UPDATE ${name} SET name = 'updated' WHERE id = 3`],
        ["delete", `DELETE FROM ${name} WHERE id = 3`],
      ] as const) {
        await sql.query("BEGIN");
        const xid = (await sql.query("SELECT pg_current_xact_id()::text AS xid")).rows[0].xid;
        await sql.query(statement);
        await sql.query("COMMIT");
        expected.push({ operation, txid: xid });
      }
    }

    await sql.query(
      "BEGIN; INSERT INTO projects VALUES (4, 'atomic project'); INSERT INTO labels VALUES (4, 'atomic label'); COMMIT",
    );
    await waitForCount(runtime, 13);
    const raw = await runtime.runPromise(collectRaw);

    const live = Schema.decodeUnknownSync(
      Schema.Array(
        Schema.Struct({
          headers: Schema.Struct({
            operation: Schema.String,
            txid: Schema.String,
            offset: Schema.String,
            timestamp: Schema.String,
          }),
        }),
      ),
    )(raw.slice(5));

    expect(
      Array.map(live.slice(0, 6), (row) => ({
        operation: row.headers.operation,
        txid: row.headers.txid,
      })),
    ).toEqual(expected);
    expect(Array.map(live, (row) => row.headers.offset)).toEqual(
      Array.sort(
        Array.map(live, (row) => row.headers.offset),
        String.Order,
      ),
    );

    for (const row of live)
      expect(new Date(row.headers.timestamp).toISOString()).toBe(row.headers.timestamp);
    expect(raw[7]).not.toHaveProperty("old_value");
    expect(raw[10]).toMatchObject({ old_value: { id: 3, name: "updated" } });
    // A second append with this same seq would be rejected. Both durable rows sharing it prove one transaction append.
    expect(live[6]?.headers.offset).toBe(live[7]?.headers.offset);
    expect(live[6]?.headers.txid).toBe(live[7]?.headers.txid);
    expect(raw[11]).toMatchObject({ type: "projects", value: { id: 4 } });
    expect(raw[12]).toMatchObject({ type: "labels", value: { id: 4 } });
    await compareDatabase(runtime);

    for (const name of ["projects", "labels"]) {
      await sql.query(`UPDATE ${name} SET id = 9 WHERE id = 1`);
    }

    await waitForCount(runtime, 17);
    await compareDatabase(runtime);
    const keyChanges = (await runtime.runPromise(collectRaw)).slice(13);
    expect(keyChanges).toMatchObject([
      { type: "projects", key: "1", headers: { operation: "delete" } },
      { type: "projects", key: "9", value: { id: 9 }, headers: { operation: "upsert" } },
      {
        type: "labels",
        key: "1",
        old_value: { id: 1, name: "seed label" },
        headers: { operation: "delete" },
      },
      { type: "labels", key: "9", value: { id: 9 }, headers: { operation: "upsert" } },
    ]);
    expect(keyChanges[0]).not.toHaveProperty("old_value");
    await runtime.dispose();
    runtime = undefined;
    await sql.query("INSERT INTO projects VALUES (5, 'stopped one')");
    await sql.query("INSERT INTO labels VALUES (5, 'stopped two')");
    runtime = start(filename);
    await ready(runtime);
    await waitForCount(runtime, 19);
    const restarted = await compareDatabase(runtime);
    expect(restarted).toHaveLength(19);
    expect(Array.filter(restarted, (event) => StreamAddress.isControl(event))).toHaveLength(2);
  }, 60000);

  // Restarts the postgres-logical container. Runs after the test above, on its runtime.
  it.skipIf(!restartEnabled)(
    "Postgres restart reconnects and streams again",
    async () => {
      if (!runtime) throw new Error("The snapshot and restart test must run first");

      const retryObserved = runtime.runPromise(
        Effect.gen(function* () {
          const cdc = yield* PostgresCdc.Service;
          yield* cdc.changes.pipe(
            Stream.filter((status) => status.state === "retrying"),
            Stream.take(1),
            Stream.runDrain,
          );
        }).pipe(Effect.timeout("20 seconds")),
      );

      // Only the postgres-logical service of the root compose project is restarted. The host port stays 54339.
      const restart = Bun.spawn(["docker", "compose", "restart", "postgres-logical"], {
        cwd: repoRoot,
        stdout: "pipe",
        stderr: "pipe",
      });

      expect(await restart.exited).toBe(0);
      await retryObserved;
      await sql.end();

      const healthy = Bun.spawn(["docker", "compose", "up", "-d", "--wait", "postgres-logical"], {
        cwd: repoRoot,
        stdout: "pipe",
        stderr: "pipe",
      });

      expect(await healthy.exited).toBe(0);
      sql = new Client({ connectionString: url });
      sql.on("error", () => {});
      await sql.connect();
      await sql.query("INSERT INTO projects VALUES (6, 'after reconnect')");
      // Use a fresh SQL connection for the final comparison and cleanup.
      await waitForCount(runtime, 20);
      expect(await compareDatabase(runtime)).toHaveLength(20);
    },
    60000,
  );
});

integration("HTTP remote sequence-conflict classification against published serve", () => {
  it("redelivery is a duplicate by reason sequence over HTTP and ACK still advances", async () => {
    const server = ManagedRuntime.make(
      Serve.layer(routes()).pipe(
        Layer.provideMerge(MemoryStorage.layerProtocol()),
        Layer.provideMerge(BunHttpServer.layer({ port: 0, hostname: "127.0.0.1" })),
      ),
    );

    let disposeRemote: (() => Promise<void>) | undefined;

    try {
      const baseUrl = await server.runPromise(
        Effect.gen(function* () {
          return HttpServer.formatAddress((yield* HttpServer.HttpServer).address);
        }),
      );

      const remote = RemoteStreams.layer(Streamsy.group(TestDb, Slots), { baseUrl }).pipe(
        Layer.provide(FetchHttpClient.layer),
      );

      const output = Layer.unwrap(
        Effect.gen(function* () {
          return outputLayer(fixtureResolved, yield* TestDb, yield* Slots);
        }),
      );

      const current = ManagedRuntime.make(output.pipe(Layer.provideMerge(remote)));
      disposeRemote = () => current.dispose();

      const messages = [
        begin,
        { tag: "insert", relation: relation(projects), new: { id: 1, name: "http" } } as const,
        commit,
      ];

      const acks: string[] = [];

      const data = await current.runPromise(
        Effect.gen(function* () {
          return yield* (yield* CdcOutput).open;
        }),
      );

      const session = {
        events: Stream.fromIterable(messages),
        acknowledge: (lsn: string) =>
          Effect.sync(() => {
            acks.push(lsn);
          }),
      };

      const consumeOptions = { maxTransactionChanges: fixtureResolved.maxTransactionChanges };
      await current.runPromise(consume(session, data, [projects], 1, consumeOptions));
      const seq = encodePosition({ generation: 1, lsn: "0/120", phase: 1 });

      const conflict = await current.runPromise(
        Effect.gen(function* () {
          return yield* (yield* TestDb).append({}, [StreamAddress.snapshotEnd()], { seq });
        }).pipe(Effect.flip),
      );

      console.log(`HTTP AppendConflict: ${JSON.stringify(conflict)}`);
      expect(conflict).toMatchObject({ _tag: "AppendConflict", reason: "sequence" });
      await current.runPromise(consume(session, data, [projects], 1, consumeOptions));
      expect(acks).toEqual(["0/120", "0/120"]);
      expect(
        await current.runPromise(
          Effect.gen(function* () {
            return (yield* (yield* TestDb).collect({})).items;
          }),
        ),
      ).toHaveLength(1);
      await current.dispose();
    } finally {
      await disposeRemote?.();
      await server.dispose();
    }
  });
});
