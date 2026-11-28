/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within its own runtime. */
/* oxlint-disable effecttsgo/node-builtin-import -- Scratch directories for the Bun SQLite fixture. */
/* oxlint-disable effecttsgo/new-promise -- Gates resolve from layer callbacks into the async test. */
/* oxlint-disable effecttsgo/global-console -- The test prints the measured keepalive progress. */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "@effect/vitest";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { Client } from "pg";
import { DurableState, StreamAddress } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { BunStorage } from "@streamsy/storage/bun";
import {
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Order,
  Schema,
  Stream,
  SubscriptionRef,
  Array,
  Schedule,
} from "effect";
import { PostgresCdc, cdcLayer } from "../../src/run.ts";
import { adminLayer } from "../../src/admin.ts";
import { ReplicationFeed, replicationLayer } from "../../src/replication.ts";
import { CdcOutput, outputLayer } from "../../src/output.ts";
import { dataAddress, type Event } from "../../src/changes.ts";
import { lsnValue } from "../../src/position.ts";
import type { CdcConfig, Row } from "../../src/options.ts";
import { assertLogicalUrl, logicalUrl, scratch } from "../support/postgres.ts";

const sourceUrl = logicalUrl;

const publication = "slice2_publication";

const slot = "slice2_slot";

const names = ["slice2_projects", "slice2_labels"];

const integration = describe.skipIf(!sourceUrl);

const brackets = (items: ReadonlyArray<Event>) =>
  Array.filter(
    items,
    (event) => StreamAddress.isControl(event) && event.headers.control === "snapshot-end",
  ).length;

const until = <A>(read: () => Promise<A>, done: (value: A) => boolean) =>
  Effect.runPromise(
    Effect.promise(read).pipe(
      Effect.repeat({ while: (value) => !done(value), schedule: Schedule.spaced("50 millis") }),
      Effect.timeout("20 seconds"),
    ),
  );

integration("Slice 2 recovery and Postgres edge cases", () => {
  let sql: Client;
  let directory: string;
  let serial = 0;
  let current: ReturnType<typeof start> | undefined;
  const parsedUrl = new URL(sourceUrl ?? "postgres://unused");
  // Request keepalive replies after about one second of idle time; library auto ACK stays disabled.
  parsedUrl.searchParams.set("options", "-c wal_sender_timeout=2000");

  const config: CdcConfig = {
    url: parsedUrl.toString(),
    publication,
    slot,
    pageSize: 1,
    tables: Array.map(names, (name) => ({ name })),
  };

  const tables = Array.map(names, (name, index) => ({
    schema: "public",
    name,
    key: "id",
    keyTypeOid: 23,
    oid: index,
  }));

  const address = dataAddress(`pg.${publication}`, tables);
  const rawAddress = StreamAddress.json(address.id, { schema: Schema.Json });

  const start = (
    filename: string,
    settings: CdcConfig = config,
    paused?: () => void,
    exported?: () => void,
  ) => {
    const output = paused
      ? Layer.effect(
          CdcOutput,
          Effect.gen(function* () {
            const base = yield* CdcOutput;
            let gated = false;

            return CdcOutput.of({
              ...base,
              open: (selected) =>
                base.open(selected).pipe(
                  Effect.map((data) => ({
                    ...data,
                    append: (...args: Parameters<typeof data.append>) =>
                      data.append(...args).pipe(
                        Effect.tap(() => {
                          if (
                            !gated &&
                            args[0].includes("-0-") &&
                            Array.some(args[1], StreamAddress.isUpsert)
                          ) {
                            gated = true;

                            return Effect.sync(paused).pipe(Effect.andThen(Effect.never));
                          }

                          return Effect.void;
                        }),
                      ),
                  })),
                ),
            });
          }),
        ).pipe(Layer.provide(outputLayer(settings)))
      : outputLayer(settings);

    // Gate the real feed after CREATE_REPLICATION_SLOT returns, before runOnce
    // can persist the exported point. Scope disposal simulates the process stop.
    const replication = exported
      ? Layer.effect(
          ReplicationFeed,
          Effect.gen(function* () {
            const base = yield* ReplicationFeed;

            return ReplicationFeed.of({
              ...base,
              exportSnapshot: () =>
                base
                  .exportSnapshot()
                  .pipe(Effect.tap(() => Effect.sync(exported).pipe(Effect.andThen(Effect.never)))),
            });
          }),
        ).pipe(Layer.provide(replicationLayer(settings)))
      : replicationLayer(settings);

    return ManagedRuntime.make(
      cdcLayer(settings).pipe(
        Layer.provide(adminLayer(settings)),
        Layer.provide(replication),
        Layer.provide(output),
        Layer.provideMerge(BunStorage.layerProtocol({ client: { filename } })),
      ),
    );
  };

  const status = (runtime: ReturnType<typeof start>, phase: "streaming" | "failed") =>
    runtime.runPromise(
      Effect.gen(function* () {
        const cdc = yield* PostgresCdc;

        const result = yield* SubscriptionRef.changes(cdc.status).pipe(
          Stream.filter((value) => value.phase === phase || value.phase === "failed"),
          Stream.runHead,
        );

        const value = Option.getOrThrow(result);

        if (phase !== "failed" && value.phase === "failed") throw new Error(value.error);

        return value;
      }).pipe(Effect.timeout("20 seconds")),
    );

  const events = (runtime: ReturnType<typeof start>) =>
    runtime.runPromise(Streams.collect(address).pipe(Effect.map((result) => result.items)));

  const compare = async (runtime: ReturnType<typeof start>, selectedNames = names) => {
    const dynamic = dataAddress(
      address.id,
      Array.map(selectedNames, (name) => ({ ...tables[0]!, name })),
    );

    const items = (await runtime.runPromise(Streams.collect(dynamic))).items;
    const materialized = DurableState.materialize(DurableState.materialized(dynamic), items);

    for (const name of selectedNames) {
      const rows = [...(materialized.rows[name]?.values() ?? [])];
      expect(
        Array.sort(
          rows,
          Order.mapInput(Order.Number, (row: Row) => Number(row.id)),
        ),
      ).toEqual((await sql.query(`SELECT * FROM ${name} ORDER BY id`)).rows);
    }

    return items;
  };

  const filename = () => join(directory, `case-${++serial}.sqlite`);

  const stop = async () => {
    await current?.dispose();
    current = undefined;
  };

  beforeAll(async () => {
    assertLogicalUrl(parsedUrl);
    await mkdir(scratch, { recursive: true });
    directory = await mkdtemp(join(scratch, "slice2-"));
    sql = new Client({ connectionString: sourceUrl });
    sql.on("error", () => {});
    await sql.connect();
  });

  const clean = async () => {
    await sql.query(
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot],
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query(
      "DROP TABLE IF EXISTS slice2_projects, slice2_labels, slice2_added, slice2_unpublished",
    );
  };

  beforeEach(async () => {
    await clean();
    await sql.query(
      "CREATE TABLE slice2_projects (id int primary key, name text); CREATE TABLE slice2_labels (id int primary key, name text); ALTER TABLE slice2_labels REPLICA IDENTITY FULL; CREATE TABLE slice2_unpublished (id int)",
    );
    await sql.query(
      "INSERT INTO slice2_projects VALUES (1, 'project'), (2, 'second'); INSERT INTO slice2_labels VALUES (1, 'label')",
    );
    await sql.query(`CREATE PUBLICATION ${publication} FOR TABLE slice2_projects, slice2_labels`);
  });
  afterEach(async () => {
    await stop();
    await clean();
  });
  afterAll(async () => {
    await sql?.end();

    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("lost slot removes stale rows with generation 2 and changed table sets re-snapshot", async () => {
    const file = filename();
    current = start(file);
    await status(current, "streaming");
    await compare(current);
    await stop();
    await sql.query("SELECT pg_drop_replication_slot($1)", [slot]);
    await sql.query("DELETE FROM slice2_projects WHERE id = 1");
    current = start(file);
    await status(current, "streaming");
    const recovered = await compare(current);
    expect(brackets(recovered)).toBe(2);
    expect(
      Array.map(Array.filter(recovered, StreamAddress.isControl).slice(-2), (event) =>
        event.headers.offset?.slice(0, 6),
      ),
    ).toEqual(["000002", "000002"]);
    await stop();
    await sql.query(
      "CREATE TABLE slice2_added (id int primary key, name text); INSERT INTO slice2_added VALUES (7, 'added')",
    );
    await sql.query(`ALTER PUBLICATION ${publication} ADD TABLE slice2_added`);
    current = start(file, {
      url: config.url,
      publication,
      slot,
      pageSize: 1,
      tables: [...config.tables, { name: "slice2_added" }],
    });
    await status(current, "streaming");
    const changed = await compare(current, [...names, "slice2_added"]);
    expect(brackets(changed)).toBe(3);
    expect(changed.at(-1)?.headers.offset?.startsWith("000003-")).toBe(true);
  });

  it("stop after replacement slot export recovers rows written while the old slot was lost", async () => {
    const file = filename();
    current = start(file);
    await status(current, "streaming");
    await compare(current);
    await stop();
    await sql.query("SELECT pg_drop_replication_slot($1)", [slot]);
    await sql.query(
      "DELETE FROM slice2_projects WHERE id = 1; INSERT INTO slice2_projects VALUES (3, 'written without slot')",
    );
    let reached!: () => void;

    const created = new Promise<void>((resolve) => {
      reached = resolve;
    });

    current = start(file, config, undefined, reached);
    await current.runPromise(PostgresCdc);
    await Effect.runPromise(Effect.promise(() => created).pipe(Effect.timeout("20 seconds")));
    expect(
      await current.runPromise(
        Effect.flatMap(CdcOutput, (output) => output.readStatus()).pipe(
          Effect.provide(outputLayer(config)),
        ),
      ),
    ).toMatchObject({
      generation: 2,
      phase: "snapshotting",
      consistentPoint: "",
    });
    expect(brackets(await events(current))).toBe(1);
    await stop();
    expect(
      (await sql.query("SELECT slot_name FROM pg_replication_slots WHERE slot_name = $1", [slot]))
        .rows,
    ).toHaveLength(1);
    current = start(file);
    await status(current, "streaming");
    const recovered = await compare(current);
    expect(brackets(recovered)).toBe(2);
    expect(recovered.at(-1)?.headers.offset?.startsWith("000003-")).toBe(true);
    expect(
      Array.some(recovered, (event) => StreamAddress.isUpsert(event) && event.value.id === 3),
    ).toBe(true);
  });

  it("interrupted real snapshot restarts with a new complete bracket", async () => {
    const file = filename();
    let reached!: () => void;

    const pageDurable = new Promise<void>((resolve) => {
      reached = resolve;
    });

    current = start(file, config, reached);
    // Trigger lazy runtime construction while waiting for the durable-page gate.
    await current.runPromise(PostgresCdc);
    await pageDurable;
    const partial = await events(current);
    expect(brackets(partial)).toBe(0);
    expect(Array.some(partial, StreamAddress.isUpsert)).toBe(true);
    await stop();
    await sql.query(
      "DELETE FROM slice2_labels WHERE id = 1; INSERT INTO slice2_projects VALUES (3, 'after interruption')",
    );
    current = start(file);
    await status(current, "streaming");
    const recovered = await compare(current);
    expect(brackets(recovered)).toBe(1);
    expect(recovered.at(-1)?.headers.offset?.startsWith("000002-")).toBe(true);
    expect(
      Array.map(Array.filter(recovered, StreamAddress.isControl), (event) => event.headers.control),
    ).toEqual(["snapshot-start", "snapshot-start", "snapshot-end"]);
  });

  it("truncate resets at a WAL position then re-snapshots both tables in the next generation", async () => {
    current = start(filename());
    await status(current, "streaming");
    await sql.query(
      "BEGIN; INSERT INTO slice2_projects VALUES (3, 'same transaction'); TRUNCATE slice2_labels; INSERT INTO slice2_labels VALUES (4, 'after truncate'); COMMIT",
    );

    const recovered = await until(
      () => events(current!),
      (items) => brackets(items) === 2,
    );

    await compare(current);

    const reset = Option.getOrThrow(
      Array.findFirstIndex(
        recovered,
        (event) => StreamAddress.isControl(event) && event.headers.control === "reset",
      ),
    );

    expect(reset).toBeGreaterThan(0);
    expect(recovered[reset]?.headers.offset).toMatch(/^000001-[0-9a-f]{16}-1-00000000$/);
    expect(recovered[reset + 1]).toMatchObject({ headers: { control: "snapshot-start" } });
    expect(recovered[reset + 1]?.headers.offset?.startsWith("000002-")).toBe(true);
    expect(recovered[reset]!.headers.offset! < recovered[reset + 1]!.headers.offset!).toBe(true);
  });

  it("DEFAULT external TOAST fails typed; FULL replay supplies the unchanged large value", async () => {
    const large = "external-".repeat(2048);
    await sql.query(
      "ALTER TABLE slice2_projects ALTER COLUMN name SET STORAGE EXTERNAL; ALTER TABLE slice2_labels ALTER COLUMN name SET STORAGE EXTERNAL",
    );
    await sql.query("UPDATE slice2_projects SET name = $1", [large]);
    await sql.query("UPDATE slice2_labels SET name = $1", [large]);
    const file = filename();
    current = start(file);
    await status(current, "streaming");
    const before = await events(current);

    const confirmed = (
      await sql.query(
        "SELECT confirmed_flush_lsn::text AS lsn FROM pg_replication_slots WHERE slot_name = $1",
        [slot],
      )
    ).rows[0].lsn;

    await sql.query("UPDATE slice2_projects SET id = 9 WHERE id = 1");
    const failed = await status(current, "failed");
    expect(failed.error).toContain("UnchangedToast");
    expect(failed.error).toContain("slice2_projects");
    expect(failed.error).toContain("name");
    expect(await events(current)).toEqual(before);

    const after = (
      await sql.query(
        "SELECT confirmed_flush_lsn::text AS lsn FROM pg_replication_slots WHERE slot_name = $1",
        [slot],
      )
    ).rows[0].lsn;

    expect(lsnValue(after)).toBe(lsnValue(confirmed));
    // The old WAL was decoded under DEFAULT; changing identity cannot repair that transaction.
    // Losing the slot intentionally chooses the documented complete re-snapshot recovery path.
    await stop();
    await sql.query(
      "ALTER TABLE slice2_projects REPLICA IDENTITY FULL; SELECT pg_drop_replication_slot('slice2_slot')",
    );
    current = start(file);
    await status(current, "streaming");
    await compare(current);
    const count = (await events(current)).length;
    await sql.query(
      "UPDATE slice2_projects SET id = 10 WHERE id = 9; UPDATE slice2_labels SET id = 10 WHERE id = 1",
    );
    await until(
      () => events(current!),
      (items) => items.length === count + 4,
    );
    await compare(current);
    const wire = (await current.runPromise(Streams.collect(rawAddress))).items;
    expect(wire.slice(-4)).toMatchObject([
      { headers: { operation: "delete" }, old_value: { name: large } },
      { headers: { operation: "update" }, value: { id: 10, name: large } },
      { headers: { operation: "delete" }, old_value: { name: large } },
      { headers: { operation: "update" }, value: { id: 10, name: large } },
    ]);
  });

  it("orphan slots are replaced before the first snapshot", async () => {
    await sql.query("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", [slot]);
    current = start(filename());
    await status(current, "streaming");
    const copied = await compare(current);
    expect(brackets(copied)).toBe(1);
    expect(copied.at(-1)?.headers.offset?.startsWith("000001-")).toBe(true);
  });

  it("live non-key column changes pass through and key renames stop with RelationChanged", async () => {
    current = start(filename());
    await status(current, "streaming");
    const count = (await events(current)).length;
    await sql.query(
      "ALTER TABLE slice2_projects ADD COLUMN extra text; UPDATE slice2_projects SET extra = 'added'",
    );
    await until(
      () => events(current!),
      (items) => items.length === count + 2,
    );
    await compare(current);
    await sql.query(
      "ALTER TABLE slice2_projects DROP COLUMN extra; UPDATE slice2_projects SET name = 'dropped'",
    );
    await until(
      () => events(current!),
      (items) => items.length === count + 4,
    );
    await compare(current);
    await sql.query(
      "ALTER TABLE slice2_projects RENAME COLUMN id TO renamed; UPDATE slice2_projects SET name = 'key changed' WHERE renamed = 1",
    );
    expect((await status(current, "failed")).error).toContain("RelationChanged");
    expect((await events(current)).length).toBe(count + 4);
  });

  it("configured transaction limit stops before append and resumes after raising it", async () => {
    const file = filename();
    current = start(file, {
      url: config.url,
      publication,
      slot,
      tables: config.tables,
      maxTransactionChanges: 2,
    });
    await status(current, "streaming");
    const before = await events(current);
    await sql.query(
      "BEGIN; INSERT INTO slice2_projects VALUES (10, 'one'), (11, 'two'); INSERT INTO slice2_labels VALUES (10, 'three'); COMMIT",
    );
    expect((await status(current, "failed")).error).toContain("TransactionTooLarge");
    expect(await events(current)).toEqual(before);
    await stop();
    current = start(file);
    await status(current, "streaming");
    await until(
      () => events(current!),
      (items) => items.length === before.length + 3,
    );
    const replayed = await compare(current);
    expect(brackets(replayed)).toBe(1);
    expect(Array.map(replayed.slice(-3), (event) => event.headers.offset)).toEqual([
      replayed.at(-1)?.headers.offset,
      replayed.at(-1)?.headers.offset,
      replayed.at(-1)?.headers.offset,
    ]);
  });

  it("idle keepalive advances confirmed_flush_lsn for unpublished WAL without data appends", async () => {
    current = start(filename());
    await status(current, "streaming");
    const before = await events(current);

    const initial = (
      await sql.query(
        "SELECT confirmed_flush_lsn::text AS lsn FROM pg_replication_slots WHERE slot_name = $1",
        [slot],
      )
    ).rows[0].lsn;

    await sql.query("INSERT INTO slice2_unpublished SELECT generate_series(1, 100)");
    const target = (await sql.query("SELECT pg_current_wal_lsn()::text AS lsn")).rows[0].lsn;

    const advanced = await until(
      async () =>
        (
          await sql.query(
            "SELECT confirmed_flush_lsn::text AS lsn FROM pg_replication_slots WHERE slot_name = $1",
            [slot],
          )
        ).rows[0].lsn,
      (lsn) => lsnValue(lsn) >= lsnValue(target),
    );

    expect(lsnValue(advanced)).toBeGreaterThan(lsnValue(initial));
    expect(await events(current)).toEqual(before);
    console.log(
      `Idle ACK advanced ${initial} -> ${advanced} (target ${target}; wal_sender_timeout=2000ms)`,
    );
  });
});
