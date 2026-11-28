/* oxlint-disable effecttsgo/new-promise -- The test holds the library's async data handler open. */
/* oxlint-disable effecttsgo/node-builtin-import -- The fake replication connection is a Node EventEmitter. */
/* oxlint-disable effecttsgo/async-function -- The test drives pg-logical-replication's Promise API directly. */
/* oxlint-disable effecttsgo/global-timers -- The test waits one macrotask for the library's queue. */
import { EventEmitter } from "node:events";
import { expect, it } from "@effect/vitest";
import { LogicalReplicationService, PgoutputPlugin, type Pgoutput } from "pg-logical-replication";
import { countParsed } from "../src/replication.ts";

/** A pgoutput Begin message inside an XLogData frame at WAL position 0/`lsn`. */
const xlogBegin = (lsn: number) => {
  const frame = Buffer.alloc(25 + 21);
  frame[0] = 0x77;
  frame.writeUInt32BE(lsn, 5);
  frame[25] = 0x42;
  frame.writeBigUInt64BE(BigInt(lsn), 26);
  frame.writeBigUInt64BE(0n, 34);
  frame.writeInt32BE(lsn, 42);

  return frame;
};

/** A primary keepalive frame that asks for a reply. */
const keepaliveFrame = (lsn: number) => {
  const frame = Buffer.alloc(18);
  frame[0] = 0x6b;
  frame.writeUInt32BE(lsn, 5);
  frame[17] = 1;

  return frame;
};

// The connector decides that a heartbeat is caught up when every message the plugin
// parsed has reached its queue. That needs the library to parse each XLogData frame
// as it arrives, queue it for an async `data` handler, and emit heartbeats at once.
// This test fails when pg-logical-replication changes that order.
it("pg-logical-replication parses each frame on arrival and emits heartbeats before queued data", async () => {
  const connection = new EventEmitter();

  const service = new LogicalReplicationService(
    {},
    { acknowledge: { auto: false, timeoutSeconds: 0 }, flowControl: { enabled: true } },
  );

  // The library reaches its connection only through client(). Replace it with a fake.
  Object.assign(service, {
    client: async () => [{}, connection],
  });

  const plugin = new PgoutputPlugin({ protoVersion: 1, publicationNames: ["changes"] });
  Object.assign(plugin, { start: () => new Promise<void>(() => {}) });
  const parsed = countParsed(plugin);

  const received: Pgoutput.Message[] = [];

  const heartbeats: { readonly lsn: string; readonly parsed: number; readonly offered: number }[] =
    [];

  let release!: () => void;

  const held = new Promise<void>((resolve) => {
    release = resolve;
  });

  service.on("data", async (_lsn: string, message: Pgoutput.Message) => {
    received.push(message);
    await held;
  });
  service.on("heartbeat", (lsn: string) => {
    heartbeats.push({ lsn, parsed: parsed(), offered: received.length });
  });

  void service.subscribe(plugin, "slot", "0/0");

  // subscribe awaits client() before it listens on the connection.
  while (connection.listenerCount("copyData") === 0) await Promise.resolve();
  connection.emit("replicationStart");
  connection.emit("copyData", { chunk: xlogBegin(0x10) });
  connection.emit("copyData", { chunk: xlogBegin(0x20) });
  connection.emit("copyData", { chunk: keepaliveFrame(0x30) });

  // Both frames were parsed on arrival and wait for the data handler, while the
  // heartbeat has already arrived. So the heartbeat is not caught up.
  expect(parsed()).toBe(2);
  expect(heartbeats).toHaveLength(1);
  expect(heartbeats[0]).toMatchObject({ lsn: "0/30", parsed: 2 });
  expect(heartbeats[0]!.offered).toBeLessThan(2);
  release();
  await new Promise((resolve) => setTimeout(resolve, 0));
  expect(received).toMatchObject([
    { tag: "begin", xid: 0x10 },
    { tag: "begin", xid: 0x20 },
  ]);
});
