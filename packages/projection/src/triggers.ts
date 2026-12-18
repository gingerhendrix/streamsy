import {
  Array,
  Cause,
  Clock,
  Deferred,
  Effect,
  Option,
  Pull,
  Result,
  Schedule,
  Schema,
  Semaphore,
} from "effect";
import {
  DecodeFault,
  DurableState,
  type InvalidReadRequest,
  type OffsetGone,
  type OwnerId,
  StorageFault,
  StorageOwner,
  StreamId,
  type StreamsFault,
  Frontier,
  StreamsyOffset,
} from "@streamsy/core";
import type { Reader } from "@streamsy/core/protocol";
import { ownerParts, type ProjectionMarksApi, ZERO_OFFSET } from "@streamsy/core/internal";
import { runnerFailure } from "./failure.ts";
import type { RunnerFailure } from "./registry.ts";
import { HistoryUnavailable, InvalidSource, ProjectionFault } from "./fault.ts";
import { encodeKey } from "./unit.ts";
import { storageFault } from "./storage-fault.ts";
import { START } from "./stored-offset.ts";

import type { FrontierStream } from "./frontier-projection.ts";

const DEFAULT_LIMIT = 1_000;

/** Versions up to 0.20 saved the zero offset in place of `"-1"`. Both read from the start. */
const TriggerCursor = Schema.Union([Schema.Literal(START), StreamsyOffset]);

type TriggerCursor = typeof TriggerCursor.Type;

const decodeTriggerCursor = Schema.decodeEffect(TriggerCursor);

/** Where a cursor is in the offset order. An empty stream reports the zero offset, not `"-1"`. */
const position = (cursor: TriggerCursor): StreamsyOffset =>
  cursor === START ? ZERO_OFFSET : cursor;

const decodeFrontierMessage = Schema.decodeEffect(Schema.fromJsonString(Frontier.Message));

const decoder = new TextDecoder();

/** The parts of a trigger's stream service that the runner reads. */
interface TriggerService {
  readonly owner: OwnerId;
  readonly wire: Reader<StreamsFault>;
}

interface RemoteTrigger {
  readonly wire: Reader<StreamsFault>;
  ahead: boolean;
  changed: Deferred.Deferred<void>;
}

const invalid = (id: StreamId, message: string, cause: InvalidReadRequest) =>
  new ProjectionFault({
    phase: "read",
    reason: new InvalidSource({ message: `${message}: ${id}`, cause }),
  });

const historyUnavailable = (id: StreamId, cause: OffsetGone) =>
  new ProjectionFault({
    phase: "read",
    reason: new HistoryUnavailable({
      stream: id,
      message: `Trigger ${id} no longer has the messages after its cursor`,
      cause,
    }),
  });

const undecodable = (id: StreamId, message: string, cause: Schema.SchemaError) =>
  new ProjectionFault({
    phase: "read",
    reason: new DecodeFault({ message: `${message}: ${id}`, cause }),
  });

/** Persistent local ingestion on both hosts; process hosts also ingest and follow other owners. */
export const triggersOf = <B>(
  projection: string,
  generation: number,
  declarations: ReadonlyArray<FrontierStream<{}>>,
  match: (id: StreamId) => Option.Option<readonly [string, B]>,
  marks: ProjectionMarksApi,
  host: "process" | "wakeup" = "process",
) =>
  Effect.gen(function* () {
    const transaction = yield* StorageOwner;
    const { storage, records: owner } = ownerParts(transaction);
    const permit = yield* Semaphore.make(1);
    const cursors = new Map<string, TriggerCursor>();
    const stopped = new Map<string, RunnerFailure>();

    const streams = new Map<StreamId, string>();
    const remote = new Map<StreamId, RemoteTrigger>();

    for (const declaration of declarations) {
      const { id } = declaration.address({});

      // SAFETY: the attach signatures add each trigger class to their requirements.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion, effecttsgo/unsafe-effect-type-assertion, anti-slop/no-chained-type-assertions -- The trigger class is erased here; see SAFETY.
      const service = yield* Effect.service(
        declaration,
      ) as unknown as Effect.Effect<TriggerService>;

      // A mode, not a mistake: a trigger on another owner is followed over its wire.
      if (service.owner !== transaction.id) {
        if (host === "wakeup")
          return yield* Effect.die(
            new RangeError(
              `Trigger ${id}: ProjectionWakeup.attach accepts only triggers on its own storage owner`,
            ),
          );
        remote.set(id, {
          wire: service.wire,
          ahead: true,
          changed: yield* Deferred.make<void>(),
        });
      }

      // A missing generation cursor starts at "-1", including when only a legacy cursor exists.
      streams.set(
        id,
        encodeKey(["streamsy.projection.trigger.v1", projection, String(generation), id]),
      );
    }

    // A follower waits for a pass or reset after observing a page, rather than
    // repeatedly reading the same uncommitted page while a pass backs off.
    const changed = (state: RemoteTrigger) =>
      Effect.gen(function* () {
        const previous = state.changed;
        state.changed = yield* Deferred.make<void>();
        yield* Deferred.succeed(previous, undefined);
      });

    const cursor = (key: string) =>
      Effect.gen(function* () {
        const cached = cursors.get(key);

        if (cached !== undefined) return cached;
        const saved = yield* owner.read(key);

        const from: TriggerCursor = Option.isNone(saved)
          ? START
          : yield* decodeTriggerCursor(saved.value).pipe(
              Effect.mapError(
                (cause) =>
                  new StorageFault({
                    operation: "projection.trigger.cursor",
                    isRetryable: false,
                    message: `Invalid trigger cursor for ${projection}`,
                    cause,
                  }),
              ),
            );

        cursors.set(key, from);

        return from;
      });

    const ahead = (id: StreamId, key: string) =>
      permit.withPermit(
        Effect.gen(function* () {
          if (stopped.has(id)) return false;
          const state = remote.get(id);

          if (state !== undefined) return state.ahead;
          const record = yield* storage.record(id);

          if (Option.isNone(record) || record.value.lifecycle.softDeleted) return false;

          return record.value.currentOffset > position(yield* cursor(key));
        }),
      );

    const next = Effect.gen(function* () {
      for (const [id, key] of streams) {
        // A cursor loaded by a deadline check must not overwrite a concurrent reset.
        if (yield* ahead(id, key)) return true;
      }

      return false;
    });

    const read = Effect.gen(function* () {
      for (const [id, key] of streams) {
        if (remote.has(id)) continue;
        // Durable marks join this transaction. Private marks can survive a rollback,
        // leaving harmless work for a pass that finds nothing new.
        yield* permit.withPermit(
          Effect.suspend(() =>
            stopped.has(id)
              ? Effect.void
              : transaction
                  .withTransaction(
                    Effect.gen(function* () {
                      const record = yield* storage.record(id);
                      const found = new Set<string>();

                      if (Option.isNone(record) || record.value.lifecycle.softDeleted)
                        return { offset: undefined };
                      const from = yield* cursor(key);

                      const messages = yield* storage.messages(id, {
                        after: from === START ? undefined : from,
                        until: record.value.currentOffset,
                        limit: DEFAULT_LIMIT,
                      });

                      for (const message of messages) {
                        const event = yield* decodeFrontierMessage(
                          decoder.decode(message.data),
                        ).pipe(
                          Effect.mapError(
                            (cause) =>
                              new ProjectionFault({
                                phase: "read",
                                reason: new DecodeFault({
                                  message: `Cannot decode trigger ${id} at offset ${message.offset}`,
                                  cause,
                                }),
                              }),
                          ),
                        );

                        // Deletes request cleanup too (Projection.frontier emits them for removed sources).
                        if (!DurableState.isChange(event)) continue;

                        const binding = match(
                          StreamId.make(
                            DurableState.isUpsert(event) ? event.value.stream : event.key,
                          ),
                        );

                        if (Option.isSome(binding)) found.add(binding.value[0]);
                        else
                          yield* Effect.logWarning(
                            `Projection ${projection} skipped unmatched trigger source ${event.key} from ${id}`,
                          );
                      }

                      const last = messages.at(-1);

                      if (last === undefined) return { offset: from };

                      if (found.size > 0) yield* marks.mark(projection, [...found]);
                      yield* owner.write(key, last.offset);

                      return { offset: last.offset };
                    }),
                  )
                  .pipe(
                    Effect.catchTag("SqlError", (cause) =>
                      Effect.fail(storageFault("projection.triggers")(cause)),
                    ),
                    // Publish the cached position only after commit. On interruption or rollback,
                    // reload storage in case the transaction committed before it was interrupted.
                    Effect.tap(({ offset }) =>
                      Effect.sync(() => {
                        if (offset !== undefined) cursors.set(key, offset);
                      }),
                    ),
                    Effect.onError(() => Effect.sync(() => cursors.delete(key))),
                    Effect.catchTag("ProjectionFault", (fault) =>
                      Effect.gen(function* () {
                        const failure = runnerFailure(
                          Cause.fail(fault),
                          yield* Clock.currentTimeMillis,
                        );

                        stopped.set(id, failure);
                        yield* Effect.logError(
                          `Projection ${projection} trigger ${id} stopped`,
                          fault,
                        );
                      }),
                    ),
                  ),
          ),
        );
      }
    });

    let remoteFailed = false;

    const readRemote = Effect.gen(function* () {
      let first: StorageFault | undefined;

      for (const [id, state] of remote) {
        const key = streams.get(id)!;

        const attempt = yield* permit
          .withPermit(
            Effect.suspend(() =>
              stopped.has(id)
                ? Effect.void
                : Effect.gen(function* () {
                    let from = yield* cursor(key);

                    // Network I/O must finish before opening the local transaction.
                    const page = yield* state.wire.read(id, { offset: from, touch: false }).pipe(
                      // Save the start and read once more. It cannot loop: a read from the start
                      // has no cursor to lose, and the page that it gives ends at or above the
                      // trim point. Only another trim can cause another restart.
                      Effect.catchTag("OffsetGone", (cause) => {
                        if (from === START) return Effect.fail(cause);

                        return Effect.gen(function* () {
                          yield* Effect.logWarning(
                            `Projection ${projection} trigger ${id} no longer has the messages after ${from}. It reads from the start again`,
                          );
                          yield* transaction.withTransaction(owner.write(key, START));
                          from = START;

                          return yield* state.wire.read(id, { offset: START, touch: false });
                        });
                      }),
                      Effect.asSome,
                      Effect.catchTags({
                        StreamNotFound: () => Effect.succeedNone,
                        StreamGone: () => Effect.succeedNone,
                        InvalidReadRequest: (cause) =>
                          Effect.fail(invalid(id, "Invalid trigger read", cause)),
                        // A reader that loses the start too breaks its contract. Stop the trigger.
                        OffsetGone: (cause) => Effect.fail(historyUnavailable(id, cause)),
                        TransportFault: (cause) =>
                          Effect.fail(
                            new StorageFault({
                              operation: "projection.triggers.remote",
                              isRetryable: true,
                              message: `Cannot read remote trigger ${id}`,
                              cause,
                            }),
                          ),
                        StorageFault: (cause) =>
                          Effect.fail(
                            new StorageFault({
                              operation: "projection.triggers.remote",
                              isRetryable: true,
                              message: `Cannot read remote trigger ${id}`,
                              cause,
                            }),
                          ),
                      }),
                    );

                    if (Option.isNone(page)) {
                      state.ahead = false;

                      return;
                    }

                    const result = page.value;

                    const offset = yield* Schema.decodeEffect(StreamsyOffset)(
                      result.nextOffset,
                    ).pipe(
                      Effect.mapError((cause) =>
                        undecodable(id, "Invalid trigger page cursor", cause),
                      ),
                    );

                    const advanced = offset !== position(from);
                    const found = new Set<string>();

                    for (const message of result.messages) {
                      const event = yield* decodeFrontierMessage(decoder.decode(message.data)).pipe(
                        Effect.mapError((cause) =>
                          undecodable(id, `Cannot decode trigger page after ${from}`, cause),
                        ),
                      );

                      if (!DurableState.isChange(event)) continue;

                      const binding = match(
                        StreamId.make(
                          DurableState.isUpsert(event) ? event.value.stream : event.key,
                        ),
                      );

                      if (Option.isSome(binding)) found.add(binding.value[0]);
                      else
                        yield* Effect.logWarning(
                          `Projection ${projection} skipped unmatched trigger source ${event.key} from ${id}`,
                        );
                    }

                    // Durable marks and the page cursor commit together. Private marks
                    // can survive rollback, as on the local path above.
                    yield* transaction.withTransaction(
                      Effect.gen(function* () {
                        if (found.size > 0) yield* marks.mark(projection, [...found]);

                        if (advanced) yield* owner.write(key, offset);
                      }),
                    );
                    cursors.set(key, advanced ? offset : from);
                    state.ahead = !result.upToDate;
                    yield* changed(state);
                  }).pipe(
                    Effect.catchTag("SqlError", (cause) =>
                      Effect.fail(storageFault("projection.triggers")(cause)),
                    ),
                    Effect.onError(() =>
                      Effect.sync(() => {
                        cursors.delete(key);
                        state.ahead = false;
                      }),
                    ),
                    Effect.catchTag("ProjectionFault", (fault) =>
                      Effect.gen(function* () {
                        stopped.set(
                          id,
                          runnerFailure(Cause.fail(fault), yield* Clock.currentTimeMillis),
                        );
                        yield* changed(state);
                        yield* Effect.logError(
                          `Projection ${projection} trigger ${id} stopped`,
                          fault,
                        );
                      }),
                    ),
                  ),
            ),
          )
          .pipe(Effect.result);

        // One unavailable owner must not prevent the other remote pages from committing.
        if (Result.isFailure(attempt) && first === undefined) first = attempt.failure;
      }

      remoteFailed = first !== undefined;

      if (first !== undefined) return yield* first;

      return undefined;
    });

    const follow = (signal: Effect.Effect<void>, policy: Schedule.Schedule<unknown>) =>
      Effect.forEach(
        remote,
        ([id, state]) =>
          Effect.gen(function* () {
            const key = streams.get(id)!;
            let liveCursor: string | undefined;
            let step = yield* Schedule.toStep(policy);

            const backoff = Effect.gen(function* () {
              const now = yield* Clock.currentTimeMillis;

              const delay = yield* Effect.suspend(() => step(now, undefined)).pipe(
                Effect.map(([, duration]) => duration),
                Pull.catchDone(() => Effect.never),
                Effect.catchCause((cause) =>
                  Effect.logWarning(
                    `Projection ${projection} trigger ${id} follower retry failed`,
                    cause,
                  ).pipe(Effect.andThen(Effect.never)),
                ),
              );

              yield* Effect.sleep(delay);
            });

            while (true) {
              const snapshot = yield* permit
                .withPermit(
                  Effect.gen(function* () {
                    return {
                      from: yield* cursor(key),
                      changed: state.changed,
                      stopped: stopped.has(id),
                    };
                  }),
                )
                .pipe(Effect.result);

              if (Result.isFailure(snapshot)) {
                yield* Effect.logWarning(
                  `Projection ${projection} trigger ${id} follower cursor failed`,
                  snapshot.failure,
                );
                yield* backoff;
                continue;
              }

              const { from, changed: committed, stopped: isStopped } = snapshot.success;

              if (isStopped) {
                yield* Deferred.await(committed);
                continue;
              }

              const result = yield* state.wire
                .readNext(id, { offset: from, cursor: liveCursor, touch: false })
                .pipe(
                  Effect.asSome,
                  // No retry can succeed here. The next pass reads at this cursor, and then from
                  // the start.
                  Effect.catchTag("OffsetGone", () => Effect.succeedNone),
                  Effect.result,
                );

              if (Result.isFailure(result)) {
                yield* Effect.logWarning(
                  `Projection ${projection} trigger ${id} follower read failed`,
                  result.failure,
                );
                yield* backoff;
                continue;
              }

              const page = Option.getOrUndefined(result.success);
              liveCursor = page?.cursor;
              step = yield* Schedule.toStep(policy);

              // Take `state.changed` after the page arrives, under the permit that
              // `readRemote` holds. A pass that ran while readNext was in flight has
              // already completed the snapshot's deferred, and awaiting it would read
              // again from the old offset.
              if (
                page === undefined ||
                page.messages.length > 0 ||
                page.nextOffset > position(from)
              ) {
                const wait = yield* permit.withPermit(
                  Effect.gen(function* () {
                    if (stopped.has(id)) return Option.some(state.changed);

                    // A pass ingested the page while readNext was in flight: read from the new cursor.
                    if ((yield* cursor(key)) !== from) return Option.none();

                    state.ahead = true;
                    yield* signal;

                    return Option.some(state.changed);
                  }),
                );

                if (Option.isSome(wait)) yield* Deferred.await(wait.value);
              } else if (page.closed) {
                yield* Deferred.await(yield* permit.withPermit(Effect.sync(() => state.changed)));
              }
              // timedOut answers loop directly; the server supplies the long-poll wait.
            }
          }).pipe(Effect.forkScoped),
        { discard: true },
      );

    const rescan = (id: string) =>
      permit.withPermit(
        Effect.gen(function* () {
          const key = streams.get(StreamId.make(id));

          if (key === undefined)
            return yield* Effect.die(
              new RangeError(`Projection ${projection} has no trigger ${id}`),
            );
          yield* transaction.withTransaction(owner.write(key, START)).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                cursors.set(key, START);
                stopped.delete(id);
                const state = remote.get(StreamId.make(id));

                if (state !== undefined) state.ahead = true;
              }),
            ),
            Effect.tap(() => {
              const state = remote.get(StreamId.make(id));

              return state === undefined ? Effect.void : changed(state);
            }),
            Effect.onError(() => Effect.sync(() => cursors.delete(key))),
          );

          return undefined;
        }),
      );

    return {
      next,
      read,
      readRemote,
      retrying: () => remoteFailed,
      follow,
      rescan,
      retry: () =>
        permit.withPermit(
          Effect.gen(function* () {
            stopped.clear();

            for (const state of remote.values()) {
              state.ahead = true;
              yield* changed(state);
            }
          }),
        ),
      status: () =>
        Array.map([...streams.keys()], (stream) => ({
          stream,
          failure: Option.fromUndefinedOr(stopped.get(stream)),
        })),
    };
  });
