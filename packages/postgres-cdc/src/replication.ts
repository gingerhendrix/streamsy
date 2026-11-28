import { Context, Effect, Layer, Queue, Schema, Stream, type Scope } from "effect";
import { Client } from "pg";
import {
  LogicalReplicationService,
  PgoutputPlugin,
  type Pgoutput,
  type ReplicationClientConfig,
} from "pg-logical-replication";
import type { CdcConfig } from "./options.ts";
import { quoteIdentifier } from "./options.ts";
import { PostgresUnavailable, ReplicationDisconnected } from "./errors.ts";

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
  readonly events: Stream.Stream<Message, ReplicationDisconnected>;
  readonly acknowledge: (lsn: string) => Effect.Effect<void, ReplicationDisconnected>;
}

export interface ExportedSnapshot {
  readonly lsn: string;
  readonly name: string;
}

// oxlint-disable-next-line effecttsgo/lazy-effect -- Imported unchanged; each call starts a fresh operation. The service surface is redesigned later.
export class ReplicationFeed extends Context.Service<
  ReplicationFeed,
  {
    readonly exportSnapshot: () => Effect.Effect<
      ExportedSnapshot,
      PostgresUnavailable,
      Scope.Scope
    >;
    readonly connect: (
      lsn: string,
    ) => Effect.Effect<FeedSession, ReplicationDisconnected, Scope.Scope>;
  }
>()("@streamsy/postgres-cdc/ReplicationFeed") {}

const SlotResult = Schema.Struct({ consistent_point: Schema.String, snapshot_name: Schema.String });

export const replicationLayer = (config: CdcConfig) =>
  Layer.effect(
    ReplicationFeed,
    Effect.succeed(
      ReplicationFeed.of({
        exportSnapshot: Effect.fn("ReplicationFeed.exportSnapshot")(function* () {
          const clientConfig: ReplicationClientConfig = {
            connectionString: config.url,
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
            catch: (cause) => new PostgresUnavailable({ cause }),
          });

          const result = yield* Effect.tryPromise({
            try: () =>
              client.query(
                `CREATE_REPLICATION_SLOT ${quoteIdentifier(config.slot)} LOGICAL pgoutput EXPORT_SNAPSHOT`,
              ),
            catch: (cause) => new PostgresUnavailable({ cause }),
          });

          const row = yield* Schema.decodeUnknownEffect(SlotResult)(result.rows[0]).pipe(
            Effect.mapError((cause) => new PostgresUnavailable({ cause })),
          );

          return { lsn: row.consistent_point, name: row.snapshot_name };
        }),
        connect: Effect.fn("ReplicationFeed.connect")(function* (lsn: string) {
          const queue = yield* Queue.make<Message, ReplicationDisconnected>({ capacity: 256 });

          const service = new LogicalReplicationService(
            { connectionString: config.url },
            {
              acknowledge: { auto: false, timeoutSeconds: 0 },
              flowControl: { enabled: true },
            },
          );

          yield* Effect.addFinalizer(() =>
            Effect.gen(function* () {
              yield* Queue.fail(queue, new ReplicationDisconnected({ cause: "Scope closed" }));
              yield* Effect.promise(() => service.destroy()).pipe(Effect.ignore);
            }),
          );

          const fail = (cause: unknown) =>
            // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- Imported unchanged; pg-logical-replication callbacks run outside the fiber.
            Effect.runPromise(Queue.fail(queue, new ReplicationDisconnected({ cause })));

          service.on("error", (cause) => {
            void fail(cause);
          });
          let parsed = 0;
          let offered = 0;

          const plugin = new PgoutputPlugin({
            protoVersion: 1,
            publicationNames: [config.publication],
          });

          const parse = plugin.parse.bind(plugin);
          plugin.parse = (buffer) => {
            const message = parse(buffer);
            parsed++;

            return message;
          };

          service.on("data", (_lsn: string, message: Pgoutput.Message) =>
            // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- Imported unchanged; pg-logical-replication callbacks run outside the fiber.
            Effect.runPromise(Queue.offer(queue, message)).then(() => {
              offered++;
            }),
          );
          // Library heartbeats bypass its flow-control queue. Capture whether all preceding
          // parsed WAL has reached our queue; the sole consumer decides the safe ACK.
          service.on("heartbeat", (walEnd, _timestamp, respond) => {
            // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- Imported unchanged; pg-logical-replication callbacks run outside the fiber.
            void Effect.runPromise(
              Queue.offer(queue, {
                tag: "keepalive",
                walEnd,
                respond,
                caughtUp: parsed === offered,
              }),
            ).catch(fail);
          });
          void service
            .subscribe(plugin, config.slot, lsn)
            .then(() => fail("Replication connection ended"), fail);

          return {
            startLsn: lsn,
            events: Stream.fromQueue(queue),
            // oxlint-disable-next-line typescript/consistent-return -- Imported unchanged; the generator returns only through yield* of a failure.
            acknowledge: Effect.fn("ReplicationFeed.acknowledge")(function* (commitLsn: string) {
              const ok = yield* Effect.tryPromise({
                try: () => service.acknowledge(commitLsn),
                catch: (cause) => new ReplicationDisconnected({ cause }),
              });

              if (!ok)
                return yield* new ReplicationDisconnected({
                  cause: "Replication connection stopped before ACK",
                });
            }),
          };
        }),
      }),
    ),
  );
