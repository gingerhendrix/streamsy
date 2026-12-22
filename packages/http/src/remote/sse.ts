import { Effect, Exit, Fiber, Scope, Semaphore } from "effect";
import type { TransportFault } from "@streamsy/core";
import type { ReadNextError } from "@streamsy/core";
import type { ReadNextOptions } from "@streamsy/core";
import type { ReadNextResult } from "@streamsy/core";
import type { Reader } from "@streamsy/core/protocol";
import type { StreamId } from "@streamsy/core";

type ReadBatch = Effect.Effect<ReadNextResult, ReadNextError | TransportFault>;

type Open = (
  id: StreamId,
  input: ReadNextOptions,
) => Effect.Effect<
  ReadNextResult | { readonly pull: ReadBatch },
  ReadNextError | TransportFault,
  Scope.Scope
>;

interface Connection {
  readonly scope: Scope.Closeable;
  /** The `touch` flag the connection opened with. An omitted flag counts as true. */
  readonly touch: boolean;
  pull?: ReadBatch;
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
}

interface Idle {
  fiber?: Fiber.Fiber<void>;
}

const idleTimeout = "30 seconds";

const discard = (slot: Slot) =>
  Effect.suspend(() => {
    const connection = slot.connection;
    slot.connection = undefined;

    return connection === undefined ? Effect.void : Scope.close(connection.scope, Exit.void);
  });

/** The `touch` flag that a read asks for. An omitted flag renews the TTL. */
const touchOf = (input: ReadNextOptions) => input.touch !== false;

/**
 * Serialize pulls by stream. A caller at a different position, or with a different `touch`
 * flag, gets a fresh connection.
 */
export const sseReadNext = (owner: Scope.Scope, open: Open): Reader<TransportFault>["readNext"] => {
  const slots = new Map<StreamId, Slot>();

  const acquire = (id: StreamId) =>
    Effect.gen(function* () {
      let slot = slots.get(id);

      if (slot === undefined) {
        slot = { lock: Semaphore.makeUnsafe(1), users: 0 };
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

  const fresh = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    Effect.gen(function* () {
      const connection = yield* Scope.fork(owner).pipe(
        Effect.map((scope): Connection => ({
          ...input,
          scope,
          touch: touchOf(input),
          atStart: input.offset === "-1",
        })),
        Effect.tap((opened) =>
          Effect.sync(() => {
            slot.connection = opened;
          }),
        ),
        Effect.uninterruptible,
      );

      const opened = yield* open(id, input).pipe(
        Effect.provideService(Scope.Scope, connection.scope),
      );

      if (!("pull" in opened)) return opened;
      connection.pull = opened.pull;

      return yield* opened.pull;
    });

  const read = (id: StreamId, input: ReadNextOptions, slot: Slot) =>
    Effect.gen(function* () {
      const connection = slot.connection;

      if (
        connection?.pull !== undefined &&
        (connection.offset === input.offset || (connection.atStart && input.offset === "-1")) &&
        connection.touch === touchOf(input) &&
        (input.cursor === undefined || connection.cursor === input.cursor)
      ) {
        const batch = yield* connection.pull.pipe(
          // A cached body may have gone away while the caller was between pulls.
          // Open once from the requested position before surfacing a retryable fault.
          Effect.catchTag("TransportFault", (fault) =>
            fault.isRetryable ? Effect.void : Effect.fail(fault),
          ),
        );

        if (batch !== undefined) return batch;
      }

      yield* discard(slot);

      return yield* fresh(id, input, slot);
    }).pipe(
      Effect.onExit((exit) => {
        const connection = slot.connection;

        if (Exit.isFailure(exit) || exit.value.closed || connection?.pull === undefined)
          return discard(slot);

        return Effect.sync(() => {
          connection.offset = exit.value.nextOffset;
          connection.cursor = exit.value.cursor;

          if (exit.value.messages.length > 0) connection.atStart = false;
        });
      }),
    );

  return (id, input) =>
    Effect.acquireUseRelease(
      acquire(id),
      (slot) => slot.lock.withPermit(read(id, input, slot)),
      (slot) => release(id, slot),
    );
};
