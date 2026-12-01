/* oxlint-disable effecttsgo/async-function -- pg owns the database fixtures. */
/* oxlint-disable effecttsgo/global-timers -- The test releases a held slot after a real delay. */
import { afterAll, beforeAll, describe, expect, it } from "@effect/vitest";
import { Client } from "pg";
import type { ReplicationClientConfig } from "pg-logical-replication";
import { Effect, Redacted } from "effect";
import { PostgresCdc } from "../../src/index.ts";
import { assertLogicalUrl, logicalUrl } from "../support/postgres.ts";

const sourceUrl = logicalUrl;

const slot = "drop_slot_test";

const integration = describe.skipIf(!sourceUrl);

integration("PostgresCdc.dropSlot against Postgres", () => {
  const url = sourceUrl ?? "";
  const admin = new Client({ connectionString: url });

  const slots = async () =>
    (await admin.query("SELECT active FROM pg_replication_slots WHERE slot_name = $1", [slot]))
      .rows;

  const create = () =>
    admin.query("SELECT pg_create_logical_replication_slot($1, 'pgoutput')", [slot]);

  beforeAll(async () => {
    assertLogicalUrl(new URL(url));
    await admin.connect();

    if ((await slots()).length > 0)
      await admin.query("SELECT pg_drop_replication_slot($1)", [slot]);
  });

  afterAll(async () => {
    if ((await slots()).length > 0)
      await admin.query("SELECT pg_drop_replication_slot($1)", [slot]);
    await admin.end();
  });

  it("drops an inactive slot, then reports the missing slot as absent", async () => {
    await create();
    expect(await Effect.runPromise(PostgresCdc.dropSlot(Redacted.make(url), slot))).toBe("dropped");
    expect(await slots()).toEqual([]);
    expect(await Effect.runPromise(PostgresCdc.dropSlot(Redacted.make(url), slot))).toBe("absent");
  });

  it("waits for a walsender to release the slot", async () => {
    await create();
    const config: ReplicationClientConfig = { connectionString: url, replication: "database" };
    const holder = new Client(config);
    holder.on("error", () => {});
    await holder.connect();
    // The query never resolves: the connection stays in replication mode and holds the slot.
    void holder
      .query(
        `START_REPLICATION SLOT "${slot}" LOGICAL 0/0 (proto_version '1', publication_names 'none')`,
      )
      .catch(() => {});

    await expect.poll(slots).toEqual([{ active: true }]);
    setTimeout(() => void holder.end().catch(() => {}), 1200);

    expect(await Effect.runPromise(PostgresCdc.dropSlot(Redacted.make(url), slot))).toBe("dropped");
    expect(await slots()).toEqual([]);
  });

  it("fails with a fault that is not retried when the role may not connect", async () => {
    const denied = new URL(url);
    denied.password = "wrong-password";

    const exit = await Effect.runPromiseExit(
      PostgresCdc.dropSlot(Redacted.make(denied.href), slot),
    );

    expect(exit).toMatchObject({
      _tag: "Failure",
      cause: { reasons: [{ error: { _tag: "PostgresFault", isRetryable: false } }] },
    });
  });
});
