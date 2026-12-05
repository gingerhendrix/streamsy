/* oxlint-disable effecttsgo/async-function -- Bun and pg own the database fixtures. */
/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its host within its own runtime. */
/* oxlint-disable effecttsgo/node-builtin-import -- Scratch directories for the Bun SQLite fixture. */
/* oxlint-disable effecttsgo/new-promise -- Gates resolve from layer callbacks into the async test. */
/* oxlint-disable effecttsgo/global-console -- The test prints the measured keepalive progress. */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "@effect/vitest";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { Client } from "pg";
import { PgClient } from "@effect/sql-pg";
import { DurableState, StreamAddress, Streamsy, type StorageOwner } from "@streamsy/core";
import { Protocol, Streams } from "@streamsy/core/protocol";
import { BunStorage } from "@streamsy/storage/bun";
import {
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Order,
  Redacted,
  Schema,
  Stream,
  Array,
  Schedule,
} from "effect";
import { PostgresCdc } from "../../src/index.ts";
import { adminLayer } from "../../src/admin.ts";
import { ReplicationFeed, replicationLayer } from "../../src/replication.ts";
import { CdcOutput, outputLayer, Slots, type DataOutput } from "../../src/output.ts";
import { lsnValue } from "../../src/position.ts";
import { layerWith, type MakeServices } from "../../src/run.ts";
import { snapshotLayer } from "../../src/snapshot.ts";
import { assertLogicalUrl, logicalUrl, scratch } from "../support/postgres.ts";

const sourceUrl = logicalUrl;

const publication = "slice2_publication";

const slot = "slice2_slot";

const names = ["slice2_projects", "slice2_labels"];

const Item = Schema.Struct({
  id: Schema.Int,
  name: Schema.NullOr(Schema.String),
  extra: Schema.optionalKey(Schema.NullOr(Schema.String)),
});

type Item = typeof Item.Type;

const item = { schema: Item, key: "id" } as const;

class Slice2 extends Streamsy.state<Slice2>()("PostgresCdcTest/Slice2", "pg/slice2", {
  collections: { slice2_projects: item, slice2_labels: item },
}) {}

/** The same output stream after slice2_added joins the publication. */
class Slice2Added extends Streamsy.state<Slice2Added>()(
  "PostgresCdcTest/Slice2Added",
  "pg/slice2",
  {
    collections: { slice2_projects: item, slice2_labels: item, slice2_added: item },
  },
) {}

type Event = DurableState.CollectionsEvent<typeof Slice2Added.collections>;

const integration = describe.skipIf(!sourceUrl);

const brackets = (items: ReadonlyArray<Event>) =>
  Array.filter(
    items,
    (event) => DurableState.isControl(event) && event.headers.control === "snapshot-end",
  ).length;

/**
 * The source position of the last change stamped with the default txid `<position>:<index>`.
 * Snapshot rows carry it. Streamed changes carry the Postgres xid instead, and controls carry none.
 */
const lastPosition = (items: ReadonlyArray<Event>) =>
  Array.findLast(Array.filter(items, DurableState.isChange), (event) =>
    /^[0-9a-f]{6}-[0-9a-f]{16}-[01]-[0-9a-f]{8}:[0-9]+$/.test(event.headers.txid ?? ""),
  ).pipe(
    Option.map((event) => event.headers.txid ?? ""),
    Option.getOrElse(() => ""),
  );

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

  const base = {
    url: Redacted.make(parsedUrl.toString()),
    publication,
    slot,
    pageSize: 1,
  };

  interface Start {
    /** Declare slice2_added too. */
    readonly added?: boolean;
    readonly maxTransactionChanges?: number;
    /** Called once the first snapshot page with rows is durable. The pass then stops there. */
    readonly paused?: () => void;
    /** Called once CREATE_REPLICATION_SLOT returns. The pass then stops there. */
    readonly exported?: () => void;
  }

  // Each pass gets the real services, with the output or the feed gated when asked.
  const services =
    (settings: Start): MakeServices<unknown> =>
    (resolved, data, slots) => {
      const { paused, exported } = settings;
      const plainOutput = outputLayer(resolved, data, slots);

      const output = paused
        ? Layer.effect(
            CdcOutput,
            Effect.gen(function* () {
              const inner = yield* CdcOutput;
              let gated = false;

              return CdcOutput.of({
                ...inner,
                open: inner.open.pipe(
                  Effect.map((opened): DataOutput => ({
                    ...opened,
                    append: (seq, items) =>
                      opened.append(seq, items).pipe(
                        Effect.tap(() => {
                          if (
                            !gated &&
                            seq.includes("-0-") &&
                            Array.some(items, DurableState.isUpsert)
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
          ).pipe(Layer.provide(plainOutput))
        : plainOutput;

      // Gate the real feed after CREATE_REPLICATION_SLOT returns, before the pass can
      // persist the exported point. Disposing the runtime simulates the process stop.
      const replication = exported
        ? Layer.effect(
            ReplicationFeed,
            Effect.gen(function* () {
              const feed = yield* ReplicationFeed;

              return ReplicationFeed.of({
                ...feed,
                exportSnapshot: feed.exportSnapshot.pipe(
                  Effect.tap(() => Effect.sync(exported).pipe(Effect.andThen(Effect.never))),
                ),
              });
            }),
          ).pipe(Layer.provide(replicationLayer(resolved)))
        : replicationLayer(resolved);

      return Layer.mergeAll(adminLayer(resolved), snapshotLayer(resolved)).pipe(
        Layer.provide(PgClient.layer({ url: resolved.url })),
        Layer.merge(replication),
        Layer.merge(output),
      );
    };

  type Runtime = ManagedRuntime.ManagedRuntime<PostgresCdc.Service | Slots | StorageOwner, never>;

  const start = (filename: string, settings: Start = {}) => {
    const limit =
      settings.maxTransactionChanges === undefined
        ? {}
        : { maxTransactionChanges: settings.maxTransactionChanges };

    const host = <Self, C extends typeof Slice2Added.collections | typeof Slice2.collections>(
      output: Parameters<typeof layerWith<Self, C, unknown>>[0]["output"],
      group: Parameters<typeof BunStorage.layer>[0],
    ) =>
      layerWith({ ...base, ...limit, output }, services(settings)).pipe(
        Layer.provideMerge(BunStorage.layer(group, { client: { filename } })),
        Layer.orDie,
      );

    const runtime: Runtime = settings.added
      ? ManagedRuntime.make(host(Slice2Added.address(), Streamsy.group(Slice2Added, Slots)))
      : ManagedRuntime.make(host(Slice2.address(), Streamsy.group(Slice2, Slots)));

    return runtime;
  };

  /** The first status in `state`, or the failure. Returns the failure as text. */
  const status = (runtime: Runtime, state: "streaming" | "failed") =>
    runtime.runPromise(
      Effect.gen(function* () {
        const cdc = yield* PostgresCdc.Service;

        const result = yield* cdc.changes.pipe(
          Stream.filter((value) => value.state === state || value.state === "failed"),
          Stream.runHead,
        );

        const value = Option.getOrThrow(result);

        const error = Option.match(value.failure, {
          onNone: () => "",
          onSome: (failure) => `${failure.tag}: ${failure.message}`,
        });

        if (state !== "failed" && value.state === "failed") throw new Error(error);

        return { ...value, error };
      }).pipe(Effect.timeout("20 seconds")),
    );

  // Tests read the output over their own protocol on the same storage. Reads need no owner.
  const reader = Protocol.layer();

  /** The output's items, read with the declaration that knows every collection. */
  const events = (runtime: Runtime) =>
    runtime.runPromise(
      Streams.collect(Slice2Added.address()).pipe(
        Effect.map((result) => result.items),
        Effect.provide(reader),
      ),
    );

  const rawItems = (runtime: Runtime) =>
    runtime.runPromise(
      Streams.collect(StreamAddress.json(Slice2.address().id, { schema: Schema.Json })).pipe(
        Effect.map((result) => result.items),
        Effect.provide(reader),
      ),
    );

  const slotRecord = (runtime: Runtime) =>
    runtime.runPromise(
      Effect.gen(function* () {
        const slots = yield* Slots;
        const items = (yield* slots.at({ slot }).collect()).items;

        return Option.getOrThrow(Array.findLast(items, DurableState.isUpsert)).value;
      }),
    );

  const compare = async (runtime: Runtime, selectedNames = names) => {
    const items = await events(runtime);

    const materialized = DurableState.materialize(
      DurableState.materialized(Slice2Added.address()),
      items,
    );

    for (const name of selectedNames) {
      const rows: Item[] = Option.match(
        Array.findFirst(
          ["slice2_projects", "slice2_labels", "slice2_added"] as const,
          (candidate) => candidate === name,
        ),
        { onNone: () => [], onSome: (key) => [...(materialized.rows[key]?.values() ?? [])] },
      );

      expect(
        Array.sort(
          rows,
          Order.mapInput(Order.Number, (row: Item) => row.id),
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
      Array.map(
        Array.filter(recovered, DurableState.isControl).slice(-2),
        (event) => event.headers,
      ),
    ).toEqual([{ control: "snapshot-start" }, { control: "snapshot-end" }]);
    expect(lastPosition(recovered).slice(0, 6)).toBe("000002");
    await stop();
    await sql.query(
      "CREATE TABLE slice2_added (id int primary key, name text); INSERT INTO slice2_added VALUES (7, 'added')",
    );
    await sql.query(`ALTER PUBLICATION ${publication} ADD TABLE slice2_added`);
    current = start(file, { added: true });
    await status(current, "streaming");
    const changed = await compare(current, [...names, "slice2_added"]);
    expect(brackets(changed)).toBe(3);
    expect(lastPosition(changed).startsWith("000003-")).toBe(true);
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

    current = start(file, { exported: reached });
    await current.runPromise(PostgresCdc.Service);
    await Effect.runPromise(Effect.promise(() => created).pipe(Effect.timeout("20 seconds")));
    expect(await slotRecord(current)).toMatchObject({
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
    expect(lastPosition(recovered).startsWith("000003-")).toBe(true);
    expect(
      Array.some(recovered, (event) => DurableState.isUpsert(event) && event.value.id === 3),
    ).toBe(true);
  });

  it("interrupted real snapshot restarts with a new complete bracket", async () => {
    const file = filename();
    let reached!: () => void;

    const pageDurable = new Promise<void>((resolve) => {
      reached = resolve;
    });

    current = start(file, { paused: reached });
    // Trigger lazy runtime construction while waiting for the durable-page gate.
    await current.runPromise(PostgresCdc.Service);
    await pageDurable;
    const partial = await events(current);
    expect(brackets(partial)).toBe(0);
    expect(Array.some(partial, DurableState.isUpsert)).toBe(true);
    await stop();
    await sql.query(
      "DELETE FROM slice2_labels WHERE id = 1; INSERT INTO slice2_projects VALUES (3, 'after interruption')",
    );
    current = start(file);
    await status(current, "streaming");
    const recovered = await compare(current);
    expect(brackets(recovered)).toBe(1);
    expect(lastPosition(recovered).startsWith("000002-")).toBe(true);
    expect(
      Array.map(Array.filter(recovered, DurableState.isControl), (event) => event.headers.control),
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
        (event) => DurableState.isControl(event) && event.headers.control === "reset",
      ),
    );

    expect(reset).toBeGreaterThan(0);
    expect(recovered[reset]).toEqual({ headers: { control: "reset" } });
    expect(recovered[reset + 1]).toEqual({ headers: { control: "snapshot-start" } });
    expect(lastPosition(recovered.slice(reset)).startsWith("000002-")).toBe(true);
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
    const wire = await rawItems(current);
    expect(wire.slice(-4)).toMatchObject([
      { headers: { operation: "delete" }, old_value: { name: large } },
      { headers: { operation: "upsert" }, value: { id: 10, name: large } },
      { headers: { operation: "delete" }, old_value: { name: large } },
      { headers: { operation: "upsert" }, value: { id: 10, name: large } },
    ]);
  });

  it("orphan slots are replaced before the first snapshot", async () => {
    await sql.query("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", [slot]);
    current = start(filename());
    await status(current, "streaming");
    const copied = await compare(current);
    expect(brackets(copied)).toBe(1);
    expect(lastPosition(copied).startsWith("000001-")).toBe(true);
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
    current = start(file, { maxTransactionChanges: 2 });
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
    // One transaction, one append: the three changes share the transaction's xid.
    const last = Array.filter(replayed.slice(-3), DurableState.isChange);
    expect(last).toHaveLength(3);
    expect(new Set(Array.map(last, (event) => event.headers.txid)).size).toBe(1);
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
