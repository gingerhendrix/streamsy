/**
 * `live: "websocket"` for `RemoteStreams`: one `streamsy-live.v1` socket for each stream.
 *
 * The slot, lock and idle close follow `sse.ts`. A pump fiber for each socket
 * decodes frames into a bounded queue, and `readNext` takes from the queue, so a
 * caller that is interrupted loses no frame and keeps the socket.
 */
import {
  Cause,
  Clock,
  Duration,
  Effect,
  Exit,
  Fiber,
  Option,
  Queue,
  Random,
  Record,
  Scope,
  Semaphore,
} from "effect";
import { Socket } from "effect/socket";
import {
  type ReadError,
  type ReadNextOptions,
  type ReadNextResult,
  type ReadOptions,
  type ReadResult,
  type StreamId,
  Offset,
  TransportFault,
  isRetryableFault,
} from "@streamsy/core";
import type { Reader } from "@streamsy/core/protocol";
import { LIVE_PING, LIVE_SOCKET_PROTOCOL } from "../protocol/live-frames.ts";
import {
  type End,
  type FrameDecoder,
  deadSocket,
  frameDecoder,
  socketEnd,
} from "./socket-frames.ts";
import * as Wire from "./wire.ts";

const operation = "readNext";

/** The `effect/socket` default. */
const openTimeout = "10 seconds";

/** Under sync's 30 s `confirmTimeout`, with 10 s left for the `pong`. */
const pingInterval = "15 seconds";

const frameDeadline = "25 seconds";

/** As the memory and storage readers' default `longPollTimeoutMs`. */
const waitTimeout = "30 seconds";

const idleTimeout = "30 seconds";

/** A connection that lived this long before its fault starts the reconnect delay again. */
const healthyLifeMs = 30_000;

/** After a refused upgrade, the stream uses long-poll for this long. */
const longPollMs = 5 * 60_000;

const queueCapacity = 16;

const reconnectBaseMs = 200;

const reconnectMaxMs = 30_000;

/** What the socket reader needs from the layer. */
export interface SocketTransport {
  readonly construct: Socket.WebSocketConstructor["Service"];
  readonly headers: Readonly<Record<string, string>> | undefined;
  readonly socketUrl: (id: StreamId, input: ReadNextOptions) => string;
  /** One long-poll `GET`, for a stream whose upgrade failed. */
  readonly longPoll: Reader<TransportFault>["readNext"];
  /** One plain `GET`, after close `4100`. */
  readonly read: (
    id: StreamId,
    input: ReadOptions,
  ) => Effect.Effect<ReadResult, ReadError | TransportFault>;
}

interface Connection {
  readonly scope: Scope.Closeable;
  readonly batches: Queue.Queue<ReadNextResult, End>;
  readonly decoder: FrameDecoder;
  readonly openedAt: number;
  /** What the next `readNext` must pass to reuse this socket. */
  offset: string;
  /**
   * True for a connection opened at `"-1"`, until it delivers a message. An empty stream's
   * page moves `offset` to its tail, but a caller that got no message can still ask for `"-1"`.
   */
  atStart: boolean;
  cursor?: string;
}

interface Slot {
  readonly lock: Semaphore.Semaphore;
  users: number;
  connection?: Connection;
  idle?: Idle;
  /** Set by close `4100`, cleared by an up-to-date HTTP read. */
  catchUp: boolean;
  /** Set by a failed upgrade whose long-poll succeeded. */
  longPollUntil?: number;
  /** Connections in a row that ended in a retryable fault. */
  failures: number;
}

interface Idle {
  fiber?: Fiber.Fiber<void>;
}

const discard = (slot: Slot) =>
  Effect.suspend(() => {
    const connection = slot.connection;
    slot.connection = undefined;

    return connection === undefined ? Effect.void : Scope.close(connection.scope, Exit.void);
  });

const configurationFault = (cause: unknown) =>
  new TransportFault({
    operation,
    reason: "configuration",
    message:
      "Cannot construct the live socket. With headers set, provide a WebSocketConstructor that sends handshake headers, such as BunSocket.layerWebSocketConstructor or NodeSocket.layerWebSocketConstructor, or remove headers",
    cause,
  });

const endedAfterClose = () =>
  Wire.failure(operation, "request", "Live socket ended after the stream closed");

const pumpStopped = (cause: Cause.Cause<unknown>) =>
  Wire.failure(operation, "request", "Live socket reader stopped", Cause.squash(cause));

/**
 * Frames to batches, until the socket fails. The queue then fails with how it ended.
 * A defect or an interrupt fails it with a retryable fault, so a read never waits on a dead pump.
 */
const pump = (
  id: StreamId,
  pull: Effect.Effect<ReadonlyArray<string | Uint8Array>, Socket.SocketError>,
  decoder: FrameDecoder,
  batches: Queue.Queue<ReadNextResult, End>,
) =>
  Effect.gen(function* () {
    for (;;) {
      // The deadline runs only while the pump waits on the socket, not on a full queue.
      const frames = yield* pull.pipe(
        Effect.mapError((error) => socketEnd(id, error)),
        Effect.timeoutOrElse({ duration: frameDeadline, orElse: () => Effect.fail(deadSocket()) }),
      );

      for (const frame of frames) {
        const batch = yield* decoder.push(frame);

        if (Option.isNone(batch)) continue;
        yield* Queue.offer(batches, batch.value);

        // The `1000` close that follows a closed control is not read.
        if (batch.value.closed) return yield* endedAfterClose();
      }
    }
  }).pipe(
    Effect.catch((end: End) => Queue.fail(batches, end)),
    Effect.onExit((exit) =>
      Exit.isSuccess(exit) ? Effect.void : Queue.fail(batches, pumpStopped(exit.cause)),
    ),
  );

/** The next batch, or a local timed-out result after 30 s without one. */
const take = (connection: Connection) =>
  Effect.gen(function* () {
    for (;;) {
      const next = yield* Queue.take(connection.batches).pipe(Effect.timeoutOption(waitTimeout));

      if (Option.isSome(next)) return next.value;
      const contentType = connection.decoder.contentType();

      // The connect control comes first, so the offset is a real one by now.
      if (contentType !== undefined && Offset.is(connection.offset))
        return {
          contentType,
          messages: [],
          timedOut: true,
          nextOffset: connection.offset,
          cursor: connection.cursor ?? "",
          upToDate: true,
          closed: false,
        } satisfies ReadNextResult;
    }
  });

/** Serialize reads by stream. A caller at a different position gets a fresh socket. */
export const socketReadNext = (
  owner: Scope.Scope,
  transport: SocketTransport,
): Reader<TransportFault>["readNext"] => {
  const slots = new Map<StreamId, Slot>();

  const construct = (url: string) =>
    Effect.try({
      try: () =>
        transport.headers === undefined || Record.isEmptyRecord(transport.headers)
          ? transport.construct(url, LIVE_SOCKET_PROTOCOL)
          : transport.construct(url, {
              protocols: LIVE_SOCKET_PROTOCOL,
              headers: transport.headers,
            }),
      catch: configurationFault,
    });

  /** Dials the socket in `scope`. `None` when the open fails before the upgrade. */
  const connect = (id: StreamId, input: ReadNextOptions, scope: Scope.Closeable) =>
    Effect.gen(function* () {
      const url = yield* Effect.try({
        try: () => transport.socketUrl(id, input),
        catch: configurationFault,
      });

      const ws = yield* construct(url);
      yield* Scope.addFinalizer(
        scope,
        Effect.sync(() => ws.close(1000)),
      );

      const socket = yield* Socket.fromWebSocket(Effect.succeed(ws), {
        openTimeout,
        disableReconnects: true,
      });

      // The status of a refused upgrade is hidden from the client, so any failure here falls back.
      const reader = yield* Scope.provide(socket.reader, scope).pipe(
        Effect.asSome,
        Effect.catchTag("SocketError", () => Effect.succeedNone),
      );

      if (Option.isNone(reader)) return Option.none<Connection>();
      const writer = yield* Scope.provide(socket.writer, scope);
      const batches = yield* Queue.bounded<ReadNextResult, End>(queueCapacity);
      const decoder = frameDecoder();

      const connection: Connection = {
        scope,
        batches,
        decoder,
        openedAt: yield* Clock.currentTimeMillis,
        offset: input.offset,
        atStart: input.offset === "-1",
        cursor: input.cursor,
      };

      yield* pump(id, reader.value.pull, decoder, batches).pipe(Effect.forkIn(scope));
      yield* Effect.sleep(pingInterval).pipe(
        Effect.andThen(writer.write(LIVE_PING).pipe(Effect.ignore)),
        Effect.forever,
        Effect.forkIn(scope),
      );

      return Option.some(connection);
    });

  /** Opens a socket owned by the layer. The slot holds it once it is ready. */
  const open = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const scope = yield* Scope.fork(owner);

        return yield* restore(connect(id, input, scope)).pipe(
          Effect.onExit((exit) => {
            const opened = Exit.isSuccess(exit) ? exit.value : Option.none<Connection>();

            if (Option.isSome(opened))
              return Effect.sync(() => {
                slot.connection = opened.value;
              });

            return Scope.close(scope, Exit.void);
          }),
        );
      }),
    );

  /** After `failures` faults in a row, wait before the next open. */
  const pace = (slot: Slot) =>
    Effect.gen(function* () {
      if (slot.failures === 0) return;
      const delay = Math.min(reconnectMaxMs, reconnectBaseMs * 2 ** (slot.failures - 1));
      const jitter = yield* Random.nextBetween(0.8, 1.2);
      yield* Effect.sleep(Duration.millis(Math.round(delay * jitter)));
    });

  /** One long-poll after a failed open. A success means the server refused the upgrade. */
  const fallback = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    transport.longPoll(id, input).pipe(
      Effect.tap(() =>
        Effect.gen(function* () {
          slot.longPollUntil = (yield* Clock.currentTimeMillis) + longPollMs;
          yield* Effect.logWarning(
            `The live socket upgrade failed for stream ${id}. It is read with long-poll for 5 minutes`,
          );
        }),
      ),
    );

  /** One plain HTTP page after close `4100`, until a page is up to date. */
  const catchUp = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    transport.read(id, { offset: input.offset }).pipe(
      Effect.map((page): ReadNextResult => {
        if (page.upToDate || page.closed) slot.catchUp = false;

        return { ...page, cursor: input.cursor ?? "", timedOut: page.messages.length === 0 };
      }),
    );

  const settle = (id: StreamId, input: ReadNextOptions, slot: Slot, connection: Connection) =>
    take(connection).pipe(
      Effect.tap((batch) =>
        Effect.gen(function* () {
          connection.offset = batch.nextOffset;
          connection.cursor = batch.cursor;

          if (batch.messages.length > 0) {
            connection.atStart = false;
            slot.failures = 0;
          }

          if (batch.closed) yield* discard(slot);
        }),
      ),
      Effect.tapError((end) =>
        Effect.gen(function* () {
          yield* discard(slot);

          if (!isRetryableFault(end)) return;
          const lived = (yield* Clock.currentTimeMillis) - connection.openedAt;
          slot.failures = lived >= healthyLifeMs ? 1 : slot.failures + 1;
        }),
      ),
      Effect.catchTag("CatchUpRequired", () =>
        Effect.suspend(() => {
          slot.catchUp = true;

          return catchUp(id, input, slot);
        }),
      ),
    );

  const read = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    Effect.gen(function* () {
      if (slot.longPollUntil !== undefined) {
        if (slot.longPollUntil > (yield* Clock.currentTimeMillis))
          return yield* transport.longPoll(id, input);
        slot.longPollUntil = undefined;
      }

      if (slot.catchUp) return yield* catchUp(id, input, slot);
      const current = slot.connection;

      // The SSE reuse rule: same offset, and the same cursor when the caller passes one.
      if (
        current !== undefined &&
        (current.offset === input.offset || (current.atStart && input.offset === "-1")) &&
        (input.cursor === undefined || current.cursor === input.cursor)
      )
        return yield* settle(id, input, slot, current);

      yield* discard(slot);
      yield* pace(slot);
      const opened = yield* open(id, input, slot);

      if (Option.isNone(opened)) return yield* fallback(id, input, slot);

      return yield* settle(id, input, slot, opened.value);
    });

  const acquire = (id: StreamId) =>
    Effect.gen(function* () {
      let slot = slots.get(id);

      if (slot === undefined) {
        slot = { lock: Semaphore.makeUnsafe(1), users: 0, catchUp: false, failures: 0 };
        slots.set(id, slot);
      }

      slot.users += 1;
      const idle = slot.idle;
      slot.idle = undefined;

      if (idle?.fiber !== undefined) yield* Fiber.interrupt(idle.fiber);

      return slot;
    });

  const release = (id: StreamId, slot: Slot) =>
    Effect.gen(function* () {
      slot.users -= 1;

      if (slot.users > 0) return;

      if (slot.connection === undefined) {
        // Unlike SSE, keep the state that the next call of a follow loop needs.
        const now = yield* Clock.currentTimeMillis;

        if (
          !slot.catchUp &&
          slot.failures === 0 &&
          (slot.longPollUntil === undefined || slot.longPollUntil <= now)
        )
          slots.delete(id);

        return;
      }

      const idle: Idle = {};
      slot.idle = idle;
      idle.fiber = yield* Effect.sleep(idleTimeout).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            if (slot.idle !== idle) return Effect.void;
            slots.delete(id);

            return discard(slot);
          }),
        ),
        Effect.forkIn(owner, { uninterruptible: false }),
      );
    });

  return (id, input) =>
    Effect.acquireUseRelease(
      acquire(id),
      (slot) => slot.lock.withPermit(read(id, input, slot)),
      (slot) => release(id, slot),
    );
};
