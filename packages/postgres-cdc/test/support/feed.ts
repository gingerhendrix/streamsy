import { Context, Effect, Layer, Queue, Stream } from "effect";
import { PgAdmin, type Inspection } from "../../src/admin.ts";
import type { PostgresFault } from "../../src/errors.ts";
import type { PgRow, Table } from "../../src/options.ts";
import { ReplicationFeed, type Message } from "../../src/replication.ts";
import { SnapshotCopy } from "../../src/snapshot.ts";

export class TestFeed extends Context.Service<
  TestFeed,
  {
    readonly offer: (message: Message) => Effect.Effect<boolean>;
    readonly acknowledgements: Queue.Queue<string>;
  }
>()("@streamsy/postgres-cdc/TestFeed") {}

export const testFeedLayer = Layer.effectContext(
  Effect.gen(function* () {
    const queue = yield* Queue.make<Message, PostgresFault>({ capacity: 256 });
    const acknowledgements = yield* Queue.unbounded<string>();

    const feed = ReplicationFeed.of({
      exportSnapshot: Effect.succeed({ lsn: "0/10", name: "test-snapshot" }),
      connect: (lsn) =>
        Effect.succeed({
          startLsn: lsn,
          events: Stream.fromQueue(queue),
          acknowledge: (acknowledged) =>
            Queue.offer(acknowledgements, acknowledged).pipe(Effect.asVoid),
        }),
    });

    return Context.make(ReplicationFeed, feed).pipe(
      Context.add(
        TestFeed,
        TestFeed.of({ offer: (message) => Queue.offer(queue, message), acknowledgements }),
      ),
    );
  }),
);

export const adminFixture = (inspection: Inspection) =>
  Layer.succeed(
    PgAdmin,
    PgAdmin.of({ inspect: Effect.succeed(inspection), dropSlot: Effect.void }),
  );

/** A snapshot copy that returns fixed pages, and counts its calls. */
export const snapshotFixture = (
  pages: ReadonlyArray<readonly [Table, ReadonlyArray<PgRow>]>,
  calls: { count: number } = { count: 0 },
) =>
  Layer.succeed(
    SnapshotCopy,
    SnapshotCopy.of({
      copy: (_snapshot, _tables, page) =>
        Effect.gen(function* () {
          calls.count++;

          for (const [table, rows] of pages) {
            const [first, ...rest] = rows;

            if (first !== undefined) yield* page(table, [first, ...rest]);
          }
        }),
    }),
  );
