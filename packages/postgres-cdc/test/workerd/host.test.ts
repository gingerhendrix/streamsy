/* oxlint-disable effecttsgo/async-function -- pg, Miniflare and Bun.build own the fixtures. */
/* oxlint-disable effecttsgo/node-builtin-import -- Scratch directories for the bundle and the object's storage. */
/* oxlint-disable effecttsgo/global-date -- The test compares wall-clock times from workerd and from the test process. */
/* oxlint-disable effecttsgo/crypto-random-uuid -- A unique slot name for each run, outside any Effect. */
/**
 * `CdcHost` in local workerd. The example Worker in `examples/postgres-cdc-durable-object`
 * runs in Miniflare with a SQLite-backed Durable Object and replicates from the compose
 * service `postgres-logical`. Cloudflare-only behaviour, such as deploys, stays manual.
 */
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { rmSync } from "node:fs";
import { join } from "node:path";
import { Miniflare } from "miniflare";
import { Client } from "pg";
import { Schema } from "effect";
import { assertLogicalUrl, logicalUrl, scratch } from "../support/postgres.ts";

const sourceUrl = logicalUrl;

const integration = describe.skipIf(!sourceUrl);

/** The example's publication and tables. The test creates and drops them. */
const setup = [
  "DROP PUBLICATION IF EXISTS app_changes",
  "DROP TABLE IF EXISTS public.app_tasks, public.app_projects",
  "CREATE TABLE public.app_projects (id int PRIMARY KEY, name text NOT NULL)",
  "CREATE TABLE public.app_tasks (id int PRIMARY KEY, project_id int NOT NULL, title text NOT NULL)",
  "CREATE PUBLICATION app_changes FOR TABLE public.app_projects, public.app_tasks",
];

const teardown = [
  "DROP PUBLICATION IF EXISTS app_changes",
  "DROP TABLE IF EXISTS public.app_tasks, public.app_projects",
];

/** The fields of `CdcHost.Report` that the test reads. */
const Report = Schema.Struct({
  running: Schema.Boolean,
  state: Schema.String,
  generation: Schema.NullOr(Schema.Finite),
  failure: Schema.NullOr(Schema.Struct({ message: Schema.String })),
  instance: Schema.Struct({ startedAt: Schema.Finite }),
  lastStart: Schema.NullOr(Schema.Struct({ at: Schema.Finite, reason: Schema.String })),
});

const Project = Schema.Struct({ id: Schema.Finite, name: Schema.String });

/** The rows that the example's `GET /rows` returns. */
const Rows = Schema.Struct({ projects: Schema.Array(Project) });

const Stopped = Schema.Struct({ slot: Schema.Literals(["kept", "dropped", "absent"]) });

integration("CdcHost in local workerd", () => {
  const url = sourceUrl ?? "";
  const sql = new Client({ connectionString: url });
  // A slot of its own, so a failed run never blocks the next one.
  const slot = `cdc_workerd_${crypto.randomUUID().replaceAll("-", "").slice(0, 12)}`;
  const directory = join(scratch, `workerd-${slot}`);
  const token = crypto.randomUUID();
  let scriptPath = "";
  let current: Miniflare | undefined;

  /** One object instance. Each `Miniflare` over `directory` is a new instance with the same storage. */
  const open = (options: { readonly token: boolean } = { token: true }) => {
    const base = { CDC_URL: url, CDC_SLOT: slot, CDC_ALARM_MS: "1000" };
    const bindings = options.token ? { ...base, CDC_TOKEN: token } : base;

    current = new Miniflare({
      rootPath: directory,
      modulesRoot: join(directory, "bundle"),
      scriptPath,
      modules: true,
      compatibilityDate: "2026-07-30",
      compatibilityFlags: ["nodejs_compat"],
      cf: false,
      durableObjects: { CDC: { className: "CdcObject", useSQLite: true } },
      durableObjectsPersist: join(directory, "objects"),
      bindings,
    });

    return current;
  };

  const close = async () => {
    await current?.dispose();
    current = undefined;
  };

  const request = async <S extends Schema.Top & { readonly DecodingServices: never }>(
    schema: S,
    path: string,
    method = "GET",
  ): Promise<S["Type"]> => {
    if (current === undefined) throw new Error("No Miniflare instance");

    const response = await current.dispatchFetch(`http://cdc.test${path}`, {
      method,
      headers: { authorization: `Bearer ${token}` },
    });

    const text = await response.text();

    if (response.status !== 200) throw new Error(`${path}: ${response.status} ${text}`);

    return Schema.decodeSync(Schema.fromJsonString(schema))(text);
  };

  const status = () => request(Report, "/status");

  const projects = async () => (await request(Rows, "/rows")).projects;

  const slots = async () =>
    (await sql.query("SELECT slot_name FROM pg_replication_slots WHERE slot_name = $1", [slot]))
      .rows;

  beforeAll(async () => {
    assertLogicalUrl(new URL(url));
    await sql.connect();

    for (const statement of setup) await sql.query(statement);
    await sql.query("INSERT INTO public.app_projects VALUES (1, 'snapshot')");

    const built = await Bun.build({
      entrypoints: [
        join(import.meta.dirname, "../../../../examples/postgres-cdc-durable-object/src/worker.ts"),
      ],
      outdir: join(directory, "bundle"),
      // workerd provides the Node builtins under `nodejs_compat`, and `pg` picks its
      // Cloudflare socket through the `workerd` condition.
      target: "node",
      format: "esm",
      conditions: ["workerd", "worker"],
      external: ["cloudflare:*", "node:*"],
      // The bundle's `createRequire(import.meta.url)` needs a URL, which workerd does not set.
      define: { "import.meta.url": JSON.stringify("file:///worker.js") },
    });

    if (!built.success) throw new AggregateError(built.logs, "The example Worker did not build");
    scriptPath = built.outputs[0]?.path ?? "";
  }, 60_000);

  afterAll(async () => {
    await close();

    if ((await slots()).length > 0) await sql.query("SELECT pg_drop_replication_slot($1)", [slot]);

    for (const statement of teardown) await sql.query(statement);
    await sql.end();
    rmSync(directory, { recursive: true, force: true });
  }, 30_000);

  it("refuses every request when CDC_TOKEN is unset, and a request without the token", async () => {
    const unset = await open({ token: false }).dispatchFetch("http://cdc.test/status");

    expect(unset.status).toBe(503);
    expect(await unset.text()).toBe("Set the CDC_TOKEN secret to use this Worker");
    await close();

    const wrong = await open().dispatchFetch("http://cdc.test/start", {
      method: "POST",
      headers: { authorization: "Bearer wrong" },
    });

    expect(wrong.status).toBe(401);
    await wrong.text();
  }, 30_000);

  it("start reaches streaming", async () => {
    await close();
    open();
    expect(await request(Report, "/start", "POST")).toMatchObject({ running: true });
    await expect.poll(async () => (await status()).state, { timeout: 15_000 }).toBe("streaming");
    expect(await status()).toMatchObject({ generation: 1, failure: null });
    expect(await projects()).toEqual([{ id: 1, name: "snapshot" }]);
  }, 30_000);

  it("a row inserted in Postgres arrives in the output", async () => {
    await sql.query("INSERT INTO public.app_projects VALUES (2, 'live')");
    await expect.poll(projects, { timeout: 15_000 }).toEqual([
      { id: 1, name: "snapshot" },
      { id: 2, name: "live" },
    ]);
  }, 30_000);

  it("a new instance over the same storage resumes through the alarm, with no request", async () => {
    // The old instance closes its replication connection, as after an eviction.
    await close();
    await sql.query("INSERT INTO public.app_projects VALUES (3, 'while down')");
    await open().ready;
    // No request for 4 alarm periods. Only the alarm can create the instance.
    await Bun.sleep(4000);
    const asked = Date.now();
    const report = await status();

    expect(report.instance.startedAt).toBeLessThan(asked);
    expect(report.lastStart?.at).toBeLessThan(asked);
    expect(report).toMatchObject({ running: true, generation: 1 });
    await expect.poll(async () => (await status()).state, { timeout: 15_000 }).toBe("streaming");
    // The same generation: the connector resumed from the slot with no new snapshot.
    expect((await status()).generation).toBe(1);
    await expect.poll(projects, { timeout: 15_000 }).toEqual([
      { id: 1, name: "snapshot" },
      { id: 2, name: "live" },
      { id: 3, name: "while down" },
    ]);
  }, 40_000);

  it("stop with dropSlot leaves no slot in Postgres", async () => {
    expect(await slots()).toEqual([{ slot_name: slot }]);
    expect(await request(Stopped, "/stop?drop-slot=1", "POST")).toEqual({ slot: "dropped" });
    expect(await slots()).toEqual([]);
    expect(await status()).toMatchObject({ running: false, state: "stopped" });
  }, 30_000);
});
