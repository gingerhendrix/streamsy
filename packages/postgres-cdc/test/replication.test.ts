/* oxlint-disable effecttsgo/new-promise -- The test holds the library's async data handler open. */
/* oxlint-disable effecttsgo/node-builtin-import -- The fake replication connection is a Node EventEmitter. */
/* oxlint-disable effecttsgo/async-function -- The test drives pg-logical-replication's Promise API directly. */
/* oxlint-disable effecttsgo/global-timers -- The test waits one macrotask for the library's queue. */
import { EventEmitter } from "node:events";
import { expect, it } from "@effect/vitest";
import { LogicalReplicationService, PgoutputPlugin, type Pgoutput } from "pg-logical-replication";
import { BinaryPgoutputPlugin, countParsed, createSlotCommand } from "../src/replication.ts";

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

/** A pgoutput Relation message for `public.items` with one text column, `name`. */
const relationMessage = (relationOid: number) =>
  Buffer.concat([
    Buffer.from([0x52]),
    int32(relationOid),
    Buffer.from("public\0items\0", "latin1"),
    Buffer.from([0x64]),
    int16(1),
    Buffer.from([1]),
    Buffer.from("name\0", "latin1"),
    int32(25),
    int32(-1),
  ]);

/** A pgoutput Insert message whose one column is a binary value. */
const binaryInsertMessage = (relationOid: number, value: Uint8Array) =>
  Buffer.concat([
    Buffer.from([0x49]),
    int32(relationOid),
    Buffer.from([0x4e]),
    int16(1),
    Buffer.from([0x62]),
    int32(value.byteLength),
    value,
  ]);

const int32 = (value: number) => {
  const buffer = Buffer.alloc(4);
  buffer.writeInt32BE(value);

  return buffer;
};

const int16 = (value: number) => {
  const buffer = Buffer.alloc(2);
  buffer.writeInt16BE(value);

  return buffer;
};

// pg-protocol reuses its read buffer when a socket chunk ends mid-message, so the bytes
// under a parsed message can change before the connector decodes it from the queue.
it("BinaryPgoutputPlugin values keep their bytes when the source buffer is overwritten", () => {
  const plugin = new BinaryPgoutputPlugin({ protoVersion: 1, publicationNames: ["changes"] });
  const parsed = countParsed(plugin);
  const value = Buffer.from("hello", "utf8");
  plugin.parse(relationMessage(7));

  // The message sits inside a larger buffer, as it does inside pg-protocol's.
  const insert = binaryInsertMessage(7, value);
  const protocolBuffer = Buffer.alloc(insert.byteLength + 16);
  insert.copy(protocolBuffer, 8);
  const message = plugin.parse(protocolBuffer.subarray(8, 8 + insert.byteLength));
  protocolBuffer.fill(0xff);

  if (message.tag !== "insert") throw new Error(`expected an insert, got ${message.tag}`);
  const name: unknown = message.new["name"];

  if (!(name instanceof Uint8Array)) throw new Error("expected a binary value");
  expect(Buffer.from(name).toString("utf8")).toBe("hello");
  expect(parsed()).toBe(2);
});

it("createSlotCommand adds FAILOVER only when the option asks for it", () => {
  expect(createSlotCommand({ slot: "app_slot", failover: false })).toBe(
    'CREATE_REPLICATION_SLOT "app_slot" LOGICAL pgoutput EXPORT_SNAPSHOT',
  );
  expect(createSlotCommand({ slot: "app_slot", failover: true })).toBe(
    `CREATE_REPLICATION_SLOT "app_slot" LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER true)`,
  );
});
