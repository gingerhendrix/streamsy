import { Array, Context, Effect, Layer, Queue, Redacted, Schema, Stream, type Scope } from "effect";
import { Client } from "pg";
import {
  LogicalReplicationService,
  PgoutputPlugin,
  type Pgoutput,
  type ReplicationClientConfig,
} from "pg-logical-replication";
import { quoteIdentifier, type Resolved } from "./options.ts";
import { malformedResult, PostgresFault, postgresFault } from "./errors.ts";

export type Message =
  | Pgoutput.Message
  | {
      readonly tag: "keepalive";
      readonly walEnd: string;
      readonly respond: boolean;
      // False when the library still holds WAL messages ahead of this heartbeat.
      readonly caughtUp: boolean;
    };

export interface FeedSession {
  readonly startLsn?: string;
  readonly events: Stream.Stream<Message, PostgresFault>;
  readonly acknowledge: (lsn: string) => Effect.Effect<void, PostgresFault>;
}

export interface ExportedSnapshot {
  readonly lsn: string;
  readonly name: string;
}

export class ReplicationFeed extends Context.Service<
  ReplicationFeed,
  {
    /** Create the slot and export its snapshot. The snapshot lives as long as the scope. */
    readonly exportSnapshot: Effect.Effect<ExportedSnapshot, PostgresFault, Scope.Scope>;
    readonly connect: (lsn: string) => Effect.Effect<FeedSession, PostgresFault, Scope.Scope>;
  }
>()("@streamsy/postgres-cdc/ReplicationFeed") {}

/**
 * pgoutput with `binary 'true'`. Postgres then sends each tuple value in its binary
 * send format where the type has one, and the library's parser keeps those values as
 * raw bytes for `PgTypes.decode`. Needs a Postgres 14 or later publisher.
 */
export class BinaryPgoutputPlugin extends PgoutputPlugin {
  /**
   * Parse a copy of the message. The library keeps binary values (and logical message
   * content) as `subarray` views of `buffer`, and `buffer` is a view of pg-protocol's
   * read buffer. pg-protocol reuses that buffer when a socket chunk ends mid-message,
   * so the views are overwritten before the connector decodes a queued message.
   * One copy per XLogData message makes every value own its bytes.
   */
  override parse(buffer: Buffer) {
    return super.parse(Buffer.from(buffer));
  }

  override start(client: Client, slotName: string, lastLsn: string) {
    const options = [
      `proto_version '${this.options.protoVersion}'`,
      `publication_names '${Array.join(this.options.publicationNames, ",")}'`,
      `messages '${this.options.messages ?? false}'`,
      "binary 'true'",
    ];

    return client.query(
      `START_REPLICATION SLOT ${quoteIdentifier(slotName)} LOGICAL ${lastLsn} (${Array.join(options, ", ")})`,
    );
  }
}

const SlotResult = Schema.Struct({ consistent_point: Schema.String, snapshot_name: Schema.String });

/**
 * Count the messages the plugin has parsed. The library parses each XLogData message
 * when it arrives and queues it for `data`, but emits heartbeats at once. A heartbeat
 * is caught up only when every parsed message has reached the connector's queue.
 */
export const countParsed = (plugin: PgoutputPlugin) => {
  let parsed = 0;
  const parse = plugin.parse.bind(plugin);

  plugin.parse = (buffer) => {
    const message = parse(buffer);
    parsed++;

    return message;
  };

  return () => parsed;
};

/**
 * The command that creates the slot and exports its snapshot. Without `failover` it keeps
 * the Postgres 14 form. With it, it uses the Postgres 17 option list.
 */
export const createSlotCommand = (resolved: Pick<Resolved, "slot" | "failover">) =>
  resolved.failover
    ? `CREATE_REPLICATION_SLOT ${quoteIdentifier(resolved.slot)} LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER true)`
    : `CREATE_REPLICATION_SLOT ${quoteIdentifier(resolved.slot)} LOGICAL pgoutput EXPORT_SNAPSHOT`;

const ended = (message: string) =>
  new PostgresFault({ operation: "stream", message, isRetryable: true });

export const makeFeed = (resolved: Resolved) =>
  ReplicationFeed.of({
    exportSnapshot: Effect.gen(function* () {
      const clientConfig: ReplicationClientConfig = {
        connectionString: Redacted.value(resolved.url),
        replication: "database",
      };

      const client = yield* Effect.acquireRelease(
        Effect.sync(() => new Client(clientConfig)),
        (resource) => Effect.promise(() => resource.end()).pipe(Effect.ignore),
      );

      // pg reports asynchronous socket failures even while the exporter idles.
      client.on("error", () => {});
      yield* Effect.tryPromise({
        try: () => client.connect(),
        catch: (cause) => postgresFault("connect", cause),
      });

      const result = yield* Effect.tryPromise({
        try: () => client.query(createSlotCommand(resolved)),
        catch: (cause) => postgresFault("export-snapshot", cause),
      });

      const row = yield* Schema.decodeUnknownEffect(SlotResult)(result.rows[0]).pipe(
        Effect.mapError((cause) => malformedResult("export-snapshot", cause)),
      );

      return { lsn: row.consistent_point, name: row.snapshot_name };
    }).pipe(Effect.withSpan("PostgresCdc.exportSnapshot")),
    connect: Effect.fn("PostgresCdc.connect")(function* (lsn: string) {
      const queue = yield* Queue.make<Message, PostgresFault>({ capacity: 256 });
      // The library's callbacks run outside the fiber. Run their effects with its context.
      const runPromise = Effect.runPromiseWith(yield* Effect.context());

      const service = new LogicalReplicationService(
        { connectionString: Redacted.value(resolved.url) },
        {
          acknowledge: { auto: false, timeoutSeconds: 0 },
          flowControl: { enabled: true },
        },
      );

      yield* Effect.addFinalizer(() =>
        Queue.fail(queue, ended("Replication scope closed")).pipe(
          Effect.andThen(Effect.promise(() => service.destroy()).pipe(Effect.ignore)),
        ),
      );

      const fail = (error: PostgresFault) => runPromise(Queue.fail(queue, error));

      service.on("error", (cause) => {
        void fail(postgresFault("stream", cause));
      });
      let offered = 0;

      // Binary tuples, so live values decode with PgTypes as the snapshot copy does.
      const plugin = new BinaryPgoutputPlugin({
        protoVersion: 1,
        publicationNames: [resolved.publication],
      });

      const parsed = countParsed(plugin);

      service.on("data", (_lsn: string, message: Pgoutput.Message) =>
        runPromise(Queue.offer(queue, message)).then(() => {
          offered++;
        }),
      );
      // Heartbeats bypass the library's flow-control queue. Record whether all parsed
      // WAL before it has reached our queue. The one consumer decides the safe ACK.
      service.on("heartbeat", (walEnd, _timestamp, respond) => {
        runPromise(
          Queue.offer(queue, { tag: "keepalive", walEnd, respond, caughtUp: parsed() === offered }),
        ).catch((cause: unknown) => fail(postgresFault("stream", cause)));
      });
      service.subscribe(plugin, resolved.slot, lsn).then(
        () => fail(ended("Replication connection ended")),
        (cause: unknown) => fail(postgresFault("connect", cause)),
      );

      const acknowledge = (commitLsn: string) =>
        Effect.tryPromise({
          try: () => service.acknowledge(commitLsn),
          catch: (cause) => postgresFault("acknowledge", cause),
        }).pipe(
          Effect.flatMap((ok) =>
            ok
              ? Effect.void
              : Effect.fail(
                  new PostgresFault({
                    operation: "acknowledge",
                    message: "The replication connection stopped before the acknowledgement",
                    isRetryable: true,
                  }),
                ),
          ),
          Effect.withSpan("PostgresCdc.acknowledge"),
        );

      return { startLsn: lsn, events: Stream.fromQueue(queue), acknowledge } satisfies FeedSession;
    }),
  });

export const replicationLayer = (resolved: Resolved) =>
  Layer.succeed(ReplicationFeed, makeFeed(resolved));
