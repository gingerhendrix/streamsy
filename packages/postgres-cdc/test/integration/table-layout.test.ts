import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { Client } from "pg";
import { DurableState, StreamAddress } from "@streamsy/core";
import { Streams } from "@streamsy/core/protocol";
import { BunStorage } from "@streamsy/storage/bun";
import {
  Array,
  Effect,
  Layer,
  ManagedRuntime,
  Option,
  Schedule,
  Stream,
  SubscriptionRef,
} from "effect";
import { PostgresCdc, cdcLayer } from "../../src/cdc.ts";
import { adminLayer } from "../../src/admin.ts";
import { replicationLayer } from "../../src/replication.ts";
import { CdcOutput, outputLayer, type DataOutput } from "../../src/output.ts";
import { dataAddress, type Event } from "../../src/changes.ts";
import type { CdcConfig } from "../../src/config.ts";

const sourceUrl = process.env.PGCDC_URL;

const publication = "slice3_publication";

const slot = "slice3_slot";

const names = ["slice3_projects", "slice3_labels"];

describe.skipIf(!sourceUrl)("table layout on package Postgres", () => {
  let sql: Client;
  let directory: string;
  let serial = 0;
  let current: ReturnType<typeof start> | undefined;

  const config: CdcConfig = {
    url: sourceUrl ?? "postgres://unused",
    publication,
    slot,
    layout: "table",
    pageSize: 1,
    tables: Array.map(names, (name) => ({ name })),
  };

  const table = (name: string) => ({ schema: "public", name, key: "id", keyTypeOid: 23, oid: 0 });
  const address = (name: string) => dataAddress(`pg.public.${name}`, [table(name)]);

  type Hook = (
    name: string,
    seq: string,
    events: ReadonlyArray<Event>,
    result: string,
  ) => Effect.Effect<void>;

  const start = (filename: string, settings = config, hook?: Hook) => {
    const output = hook
      ? Layer.effect(
          CdcOutput,
          Effect.gen(function* () {
            const base = yield* CdcOutput;

            return CdcOutput.of({
              ...base,
              open: (tables) =>
                base.open(tables).pipe(
                  Effect.map((data) => {
                    const targets = new Map<string, DataOutput>();

                    for (const [name, target] of data.tableOutputs ?? [])
                      targets.set(name, {
                        ...target,
                        append: (seq, events, operations) =>
                          target
                            .append(seq, events, operations)
                            .pipe(Effect.tap((result) => hook(name, seq, events, result))),
                      });

                    // Wrap the composite append too, since snapshot controls/pages fan out here.
                    return {
                      ...data,
                      tableOutputs: targets,
                      append: (seq, events, operations) =>
                        data
                          .append(seq, events, operations)
                          .pipe(Effect.tap((result) => hook("snapshot", seq, events, result))),
                    };
                  }),
                ),
            });
          }),
        ).pipe(Layer.provide(outputLayer(settings)))
      : outputLayer(settings);

    return ManagedRuntime.make(
      cdcLayer(settings).pipe(
        Layer.provide(adminLayer(settings)),
        Layer.provide(replicationLayer(settings)),
        Layer.provide(output),
        Layer.provideMerge(BunStorage.layerProtocol({ client: { filename } })),
      ),
    );
  };

  const active = () => {
    if (!current) throw new Error("Connector not started");

    return current;
  };

  const stop = async () => {
    await current?.dispose();
    current = undefined;
  };

  const streaming = () =>
    active().runPromise(
      Effect.gen(function* () {
        const cdc = yield* PostgresCdc;

        const value = Option.getOrThrow(
          yield* SubscriptionRef.changes(cdc.status).pipe(
            Stream.filter((value) => value.phase === "streaming" || value.phase === "failed"),
            Stream.runHead,
          ),
        );

        if (value.phase === "failed") throw new Error(value.error);
      }).pipe(Effect.timeout("20 seconds")),
    );

  const events = async (name: string) =>
    (await active().runPromise(Streams.collect(address(name)))).items;

  const until = <A>(read: () => Promise<A>, done: (value: A) => boolean) =>
    Effect.runPromise(
      Effect.promise(read).pipe(
        Effect.repeat({ while: (value) => !done(value), schedule: Schedule.spaced("20 millis") }),
        Effect.timeout("20 seconds"),
      ),
    );

  const ends = (items: ReadonlyArray<Event>) =>
    Array.filter(
      items,
      (item) => StreamAddress.isControl(item) && item.headers.control === "snapshot-end",
    );

  const compare = async (selected = names) => {
    for (const name of selected) {
      const rows = [
        ...(DurableState.materialize(
          DurableState.materialized(address(name)),
          await events(name),
        ).rows[name]?.values() ?? []),
      ].sort((a, b) => Number(a.id) - Number(b.id));

      expect(rows).toEqual((await sql.query(`SELECT * FROM ${name} ORDER BY id`)).rows);
    }
  };

  const filename = () => join(directory, `case-${++serial}.sqlite`);

  const clean = async () => {
    await sql.query(
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot],
    );
    await sql.query(`DROP PUBLICATION IF EXISTS ${publication}`);
    await sql.query("DROP TABLE IF EXISTS slice3_projects, slice3_labels, slice3_added");
  };

  beforeAll(async () => {
    const url = new URL(config.url);

    if (url.hostname !== "127.0.0.1" || url.port !== "54339" || url.pathname !== "/streamsy")
      throw new Error("Only package Postgres on 127.0.0.1:54339/streamsy is allowed");
    const scratch = process.env.PGCDC_SCRATCH ?? join(import.meta.dir, "../../.test-data");
    await mkdir(scratch, { recursive: true });
    directory = await mkdtemp(join(scratch, "slice3-"));
    sql = new Client({ connectionString: config.url });
    await sql.connect();
  });
  beforeEach(async () => {
    await clean();
    await sql.query(
      "CREATE TABLE slice3_projects (id int primary key, name text); CREATE TABLE slice3_labels (id int primary key, name text); ALTER TABLE slice3_labels REPLICA IDENTITY FULL; INSERT INTO slice3_projects VALUES (1, 'project'), (2, 'second'); INSERT INTO slice3_labels VALUES (1, 'label')",
    );
    await sql.query(`CREATE PUBLICATION ${publication} FOR TABLE slice3_projects, slice3_labels`);
  });
  afterEach(async () => {
    await stop();
    await clean();
  });
  afterAll(async () => {
    await sql?.end();

    if (directory) await rm(directory, { recursive: true, force: true });
  });

  test("first start brackets each table; stopped two-table append repairs by duplicate replay", async () => {
    const file = filename();
    let reached = () => {};

    const durable = new Promise<void>((resolve) => {
      reached = resolve;
    });

    let blocked = false;
    const outcomes: string[] = [];
    current = start(file, config, (name, seq, _events, result) => {
      if (!seq.includes("-1-")) return Effect.void;
      outcomes.push(`${name}:${result}`);

      if (blocked) return Effect.void;
      blocked = true;

      return Effect.sync(reached).pipe(Effect.andThen(Effect.never));
    });
    await streaming();
    await compare();

    for (const name of names) {
      const items = await events(name);
      expect(
        Array.map(Array.filter(items, StreamAddress.isControl), (event) => event.headers.control),
      ).toEqual(["snapshot-start", "snapshot-end"]);
    }

    await sql.query(
      "BEGIN; INSERT INTO slice3_projects VALUES (3, 'committed'); INSERT INTO slice3_labels VALUES (3, 'committed'); COMMIT",
    );
    await Effect.runPromise(Effect.promise(() => durable).pipe(Effect.timeout("20 seconds")));
    const partial = await Promise.all(Array.map(names, events));
    expect(
      Array.map(
        partial,
        (items) =>
          Array.filter(items, (event) => event.headers.offset?.includes("-1-") === true).length,
      ).sort((a, b) => a - b),
    ).toEqual([0, 1]);
    await stop();
    current = start(file, config, (name, seq, _events, result) =>
      Effect.sync(() => {
        if (seq.includes("-1-")) outcomes.push(`${name}:${result}`);
      }),
    );
    await streaming();

    for (const name of names)
      await until(
        () => events(name),
        (items) => Array.some(items, (item) => StreamAddress.isUpsert(item) && item.value.id === 3),
      );
    await compare();

    for (const name of names) {
      const items = await events(name);
      expect(ends(items)).toHaveLength(1);
      expect(
        Array.filter(items, (item) => item.headers.offset?.includes("-1-") === true),
      ).toHaveLength(1);
    }

    expect(Array.map(outcomes, (item) => item.split(":")[1])).toEqual([
      "appended",
      "duplicate",
      "appended",
    ]);
    expect((await events("slice3_projects")).at(-1)?.headers.offset).toBe(
      (await events("slice3_labels")).at(-1)?.headers.offset,
    );
  });

  test("truncate only resets its own stream and continues without a snapshot", async () => {
    current = start(filename());
    await streaming();
    const before = await events("slice3_projects");
    await sql.query("TRUNCATE slice3_labels");
    await until(
      () => events("slice3_labels"),
      (items) =>
        Array.some(
          items,
          (item) => StreamAddress.isControl(item) && item.headers.control === "reset",
        ),
    );
    expect(await events("slice3_projects")).toEqual(before);
    await compare();
    await sql.query(
      "BEGIN; INSERT INTO slice3_projects VALUES (3, 'other'); INSERT INTO slice3_labels VALUES (2, 'erased'); TRUNCATE slice3_labels; INSERT INTO slice3_labels VALUES (4, 'retained'); COMMIT",
    );

    const items = await until(
      () => events("slice3_labels"),
      (items) => Array.some(items, (item) => StreamAddress.isUpsert(item) && item.value.id === 4),
    );

    await compare();
    expect(ends(items)).toHaveLength(1);
    expect(items.slice(-2)).toMatchObject([
      { headers: { control: "reset" } },
      { value: { id: 4 } },
    ]);
    expect(items.at(-2)?.headers.offset).toBe(items.at(-1)?.headers.offset);
    await sql.query("UPDATE slice3_labels SET id = 5 WHERE id = 4");
    await until(
      () => events("slice3_labels"),
      (items) => Array.some(items, (item) => StreamAddress.isUpsert(item) && item.value.id === 5),
    );
    await compare();
  });

  test("lost slot brackets every table in generation 2; adding a table brackets its new stream", async () => {
    const file = filename();
    current = start(file);
    await streaming();
    await stop();
    await sql.query("SELECT pg_drop_replication_slot($1)", [slot]);
    await sql.query(
      "DELETE FROM slice3_projects WHERE id = 1; DELETE FROM slice3_labels WHERE id = 1",
    );
    current = start(file);
    await streaming();
    await compare();

    for (const name of names) {
      const items = await events(name);
      expect(ends(items)).toHaveLength(2);
      expect(items.at(-1)?.headers.offset?.startsWith("000002-")).toBe(true);
    }

    await stop();
    await sql.query(
      "CREATE TABLE slice3_added (id int primary key, name text); INSERT INTO slice3_added VALUES (7, 'new'); ALTER PUBLICATION slice3_publication ADD TABLE slice3_added",
    );
    current = start(file, {
      url: config.url,
      publication,
      slot,
      layout: "table",
      pageSize: 1,
      tables: [...config.tables, { name: "slice3_added" }],
    });
    await streaming();
    await compare([...names, "slice3_added"]);

    for (const name of [...names, "slice3_added"])
      expect((await events(name)).at(-1)?.headers.offset?.startsWith("000003-")).toBe(true);
    expect(ends(await events("slice3_added"))).toHaveLength(1);
  });

  test("interrupted table snapshot replaces incomplete brackets; orphan slot starts safely", async () => {
    await sql.query("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", [slot]);
    const file = filename();
    let reached = () => {};

    const page = new Promise<void>((resolve) => {
      reached = resolve;
    });

    current = start(file, config, (_name, seq, items) =>
      seq.includes("-0-") && Array.some(items, StreamAddress.isUpsert)
        ? Effect.sync(reached).pipe(Effect.andThen(Effect.never))
        : Effect.void,
    );
    await active().runPromise(PostgresCdc);
    await Effect.runPromise(Effect.promise(() => page).pipe(Effect.timeout("20 seconds")));
    await stop();
    await sql.query(
      "DELETE FROM slice3_projects WHERE id = 1; INSERT INTO slice3_labels VALUES (2, 'after stop')",
    );
    current = start(file);
    await streaming();
    await compare();

    for (const name of names) {
      const items = await events(name);
      expect(ends(items)).toHaveLength(1);
      expect(items.at(-1)?.headers.offset?.startsWith("000002-")).toBe(true);
    }
  });

  test("changing saved layout forces a complete snapshot instead of resuming empty streams", async () => {
    const file = filename();
    current = start(file, {
      url: config.url,
      publication,
      slot,
      tables: config.tables,
      layout: "publication",
    });
    await streaming();
    await stop();
    current = start(file);
    await streaming();
    await compare();

    for (const name of names)
      expect((await events(name)).at(-1)?.headers.offset?.startsWith("000002-")).toBe(true);
  });
});
