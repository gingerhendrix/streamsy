import { Context, Effect, Layer, Queue, Stream } from "effect";
import { PgAdmin, type Inspection } from "../../src/admin.ts";
import { ReplicationFeed, type Message } from "../../src/replication.ts";
import { ReplicationDisconnected } from "../../src/errors.ts";

export class TestFeed extends Context.Service<
  TestFeed,
  {
    readonly offer: (message: Message) => Effect.Effect<boolean>;
    readonly acknowledgements: Queue.Queue<string>;
  }
>()("@streamsy/postgres-cdc/TestFeed") {}

export const testFeedLayer = Layer.effectContext(
  Effect.gen(function* () {
    const queue = yield* Queue.make<Message, ReplicationDisconnected>({ capacity: 256 });
    const acknowledgements = yield* Queue.unbounded<string>();

    const feed = ReplicationFeed.of({
      exportSnapshot: () => Effect.succeed({ lsn: "0/10", name: "test-snapshot" }),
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
    PgAdmin.of({ inspect: () => Effect.succeed(inspection), dropSlot: () => Effect.void }),
  );
