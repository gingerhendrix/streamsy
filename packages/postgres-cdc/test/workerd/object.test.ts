/* oxlint-disable effecttsgo/async-function -- Miniflare and Bun.build own the fixture. */
/* oxlint-disable effecttsgo/node-builtin-import -- A scratch directory for the bundle and the object's storage. */
/* oxlint-disable effecttsgo/global-date -- The test compares alarm times with the wall clock. */
/* oxlint-disable effecttsgo/crypto-random-uuid -- A unique scratch directory for each run, outside any Effect. */
/**
 * `CdcHost` in a `StreamsyObject` in local workerd, with `wakeups: [CdcHost.wakeup]` beside
 * the built-in stream expiry. The real `Wakeups` scheduler owns the one alarm. The connector
 * is a fake, so this test needs no Postgres.
 */
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { rmSync } from "node:fs";
import { join } from "node:path";
import { Miniflare } from "miniflare";
import { Schema } from "effect";
import { scratch } from "../support/postgres.ts";

const Status = Schema.Struct({
  report: Schema.Struct({
    running: Schema.Boolean,
    state: Schema.String,
    alarmAt: Schema.NullOr(Schema.Finite),
  }),
  alarm: Schema.NullOr(Schema.Finite),
});

describe("CdcHost in a StreamsyObject", () => {
  const directory = join(scratch, `workerd-object-${crypto.randomUUID().slice(0, 8)}`);
  let miniflare: Miniflare | undefined;

  const send = async (
    path: string,
    init?: {
      readonly method: string;
      readonly body?: string;
      readonly headers?: Record<string, string>;
    },
  ) => {
    if (miniflare === undefined) throw new Error("No Miniflare instance");

    const response = await miniflare.dispatchFetch(`http://cdc.test${path}`, init);
    const text = await response.text();

    if (!response.ok) throw new Error(`${path}: ${response.status} ${text}`);

    return text;
  };

  const status = async (kind: "fast" | "slow") =>
    Schema.decodeSync(Schema.fromJsonString(Status))(await send(`/${kind}/cdc/status`));

  beforeAll(async () => {
    const built = await Bun.build({
      entrypoints: [join(import.meta.dirname, "support/object-worker.ts")],
      outdir: join(directory, "bundle"),
      // As in `host.test.ts`: workerd provides the Node builtins that `pg` imports.
      target: "node",
      format: "esm",
      conditions: ["workerd", "worker"],
      external: ["cloudflare:*", "node:*"],
      define: { "import.meta.url": JSON.stringify("file:///worker.js") },
    });

    if (!built.success) throw new AggregateError(built.logs, "The fixture Worker did not build");

    miniflare = new Miniflare({
      rootPath: directory,
      modulesRoot: join(directory, "bundle"),
      scriptPath: built.outputs[0]?.path ?? "",
      modules: true,
      compatibilityDate: "2026-07-30",
      compatibilityFlags: ["nodejs_compat"],
      cf: false,
      durableObjects: {
        FAST: { className: "FastObject", useSQLite: true },
        SLOW: { className: "SlowObject", useSQLite: true },
      },
      durableObjectsPersist: join(directory, "objects"),
    });
    await miniflare.ready;
  }, 60_000);

  afterAll(async () => {
    await miniflare?.dispose();
    rmSync(directory, { recursive: true, force: true });
  }, 30_000);

  it("stop leaves the expiry alarm armed", async () => {
    const created = Date.now();

    await send("/slow/streams/kept", {
      method: "PUT",
      body: "x",
      headers: { "content-type": "text/plain", "stream-ttl": "3600" },
    });
    const expiry = (await status("slow")).alarm;

    expect(expiry).not.toBeNull();
    expect(expiry).toBeGreaterThanOrEqual(created + 3_600_000);

    // The watchdog is due in 10 minutes, before the expiry, so the alarm moves to it.
    await send("/slow/cdc/start", { method: "POST" });
    const started = await status("slow");

    expect(started.report).toMatchObject({ running: true, state: "streaming" });
    expect(started.report.alarmAt).not.toBeNull();
    expect(started.alarm).toBe(started.report.alarmAt);
    expect(started.alarm).toBeLessThan(expiry ?? 0);

    // `stop` no longer deletes the alarm. A reconcile keeps an earlier alarm, and the pass
    // it brings re-arms for the expiry. The next test waits for that pass.
    expect(await send("/slow/cdc/stop", { method: "POST" })).toBe('{"slot":"kept"}');
    const stopped = await status("slow");

    expect(stopped.report).toMatchObject({ running: false, state: "stopped", alarmAt: null });
    expect(stopped.alarm).not.toBeNull();
    expect(stopped.alarm).toBeLessThanOrEqual(expiry ?? 0);
  }, 30_000);

  it("the scheduler runs the watchdog, and after stop re-arms for the expiry", async () => {
    await send("/fast/cdc/start", { method: "POST" });
    const first = (await status("fast")).report.alarmAt ?? 0;

    expect(first).toBeGreaterThan(0);
    // Each pass runs the due watchdog, which moves its deadline one second on.
    await expect
      .poll(async () => (await status("fast")).report.alarmAt ?? 0, { timeout: 10_000 })
      .toBeGreaterThan(first + 1_000);

    expect((await status("fast")).report).toMatchObject({ running: true, state: "streaming" });

    // A stream that expires in an hour. After `stop`, the next pass arms the alarm for it.
    await send("/fast/streams/kept", {
      method: "PUT",
      body: "x",
      headers: { "content-type": "text/plain", "stream-ttl": "3600" },
    });
    const expiresAfter = Date.now() + 3_000_000;

    await send("/fast/cdc/stop", { method: "POST" });
    await expect
      .poll(async () => (await status("fast")).alarm ?? 0, { timeout: 10_000 })
      .toBeGreaterThan(expiresAfter);
    expect((await status("fast")).report).toMatchObject({ running: false, alarmAt: null });

    // With the stream deleted, nothing is due, and the scheduler clears the alarm.
    await send("/fast/streams/kept", { method: "DELETE" });
    expect(await status("fast")).toMatchObject({ alarm: null });
  }, 30_000);
});
