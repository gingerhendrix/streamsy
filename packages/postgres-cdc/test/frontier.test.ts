/* oxlint-disable effecttsgo/strict-effect-provide -- Each test provides its own memory host and test feed. */
import { expect, it } from "@effect/vitest";
import { MemoryStorage, StreamAddress, Streamsy, Frontier } from "@streamsy/core";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import { Effect, Fiber, Layer, Queue, Schema, Stream } from "effect";
import { consume, type ConsumeOptions } from "../src/consume.ts";
import { resolve } from "../src/options.ts";
import { CdcOutput, outputLayer, Slots } from "../src/output.ts";
import { encodePosition } from "../src/position.ts";
import type { Message } from "../src/replication.ts";
import { pass, type StatusSink } from "../src/run.ts";
import { adminFixture, snapshotFixture, TestFeed, testFeedLayer } from "./support/feed.ts";
import {
  begin,
  commit,
  memoryOutput,
  options,
  projects,
  relation,
  Row,
  wire,
} from "./support/fixtures.ts";

class FrontierDb extends Streamsy.state<FrontierDb>()("PostgresCdcTest/FrontierDb", "pg/frontier", {
  collections: {
    projects: { schema: Row, key: "id" },
    labels: { schema: Row, key: "id" },
    progress: Frontier.collection,
  },
}) {}

const resolved = resolve({ ...options, output: FrontierDb.address(), source: "app-db" });

const target = { collection: "progress", source: "app-db" };

const withFrontier: ConsumeOptions = { maxTransactionChanges: 100000, frontier: target };

const frontierOutput = Layer.unwrap(
  Effect.gen(function* () {
    return outputLayer(resolved, (yield* FrontierDb).singleton, yield* Slots);
  }),
).pipe(Layer.provideMerge(MemoryStorage.layer(Streamsy.group(FrontierDb, Slots))));

/** The frontier output stream's items as stored JSON. */
const frontierWire = Effect.gen(function* () {
  const db = (yield* FrontierDb).singleton;

  return (yield* Streams.collect(
    StreamAddress.json(FrontierDb.address().id, { schema: Schema.Json }),
  ).pipe(Effect.provideService(StreamsReader, db.wire))).items;
});

const run = (messages: ReadonlyArray<Message>, settings: ConsumeOptions) =>
  Effect.gen(function* () {
    const data = yield* (yield* CdcOutput).open;
    yield* consume(
      { events: Stream.fromIterable(messages), acknowledge: () => Effect.void },
      data,
      [projects],
      1,
      settings,
    );
  });

const insert: Message = { tag: "insert", relation: relation(projects), new: { id: 1, name: "a" } };

const ignore: StatusSink = () => Effect.void;

const seq = encodePosition({ generation: 1, lsn: "0/120", phase: 1 });

it.effect("the frontier row is the last entry of each commit append, at the commit end LSN", () =>
  Effect.gen(function* () {
    yield* run([begin, insert, commit], withFrontier);
    expect(yield* frontierWire).toEqual([
      expect.objectContaining({
        type: "projects",
        headers: expect.objectContaining({ txid: "41" }),
      }),
      {
        type: "progress",
        key: "app-db",
        value: { stream: "app-db", offset: "0000000000000120" },
        headers: { operation: "upsert", offset: seq, txid: `${seq}:1` },
      },
    ]);
  }).pipe(Effect.provide(frontierOutput)),
);

it.effect("a commit with no mapped change still appends its frontier row", () =>
  Effect.gen(function* () {
    yield* run(
      [begin, commit, { ...begin, xid: 42 }, { ...commit, commitEndLsn: "0/1A0" }],
      withFrontier,
    );
    expect(yield* frontierWire).toMatchObject([
      { type: "progress", value: { offset: "0000000000000120" }, headers: { offset: seq } },
      {
        type: "progress",
        value: { offset: "00000000000001a0" },
        headers: { offset: encodePosition({ generation: 1, lsn: "0/1A0", phase: 1 }) },
      },
    ]);
  }).pipe(Effect.provide(frontierOutput)),
);

it.effect("a TRUNCATE commit appends the reset alone, with no frontier row", () =>
  Effect.gen(function* () {
    yield* run(
      [
        begin,
        insert,
        {
          tag: "truncate",
          cascade: false,
          restartIdentity: false,
          relations: [relation(projects)],
        },
        commit,
      ],
      withFrontier,
    );
    expect(yield* frontierWire).toEqual([
      expect.objectContaining({ headers: expect.objectContaining({ control: "reset" }) }),
    ]);
  }).pipe(Effect.provide(frontierOutput)),
);

it.effect("without a frontier collection the output is unchanged", () =>
  Effect.gen(function* () {
    yield* run([begin, commit, begin, insert, commit], { maxTransactionChanges: 100000 });
    expect(yield* wire).toMatchObject([{ type: "projects", key: "1" }]);
    expect(yield* wire).toHaveLength(1);
  }).pipe(Effect.provide(memoryOutput)),
);

it.effect("the snapshot bracket ends with the frontier row and snapshot-end in one append", () => {
  return Effect.scoped(
    Effect.gen(function* () {
      const feed = yield* TestFeed;
      const running = yield* pass(resolved, ignore).pipe(Effect.forkScoped);
      yield* feed.offer(begin);
      yield* feed.offer(commit);
      expect(yield* Queue.take(feed.acknowledgements)).toBe("0/120");
      yield* Fiber.interrupt(running);

      const end = encodePosition({ generation: 1, lsn: "0/10", phase: 0, page: 0xffffffff });
      const items = yield* frontierWire;

      expect(items).toMatchObject([
        { headers: { control: "snapshot-start" } },
        { type: "projects", key: "1" },
        {
          type: "progress",
          key: "app-db",
          value: { stream: "app-db", offset: "0000000000000010" },
          headers: { offset: end, txid: `${end}:0` },
        },
        { headers: { control: "snapshot-end", offset: end } },
        { type: "progress", value: { offset: "0000000000000120" }, headers: { offset: seq } },
      ]);
      expect(items).toHaveLength(5);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        frontierOutput,
        testFeedLayer,
        adminFixture({ tables: [projects], slot: undefined }),
        snapshotFixture([[projects, [{ id: 1, name: "row" }]]]),
      ),
    ),
  );
});
