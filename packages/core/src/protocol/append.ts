// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Array, Clock, Effect, Predicate, Option, Schema } from "effect";
import type { StorageShape } from "../storage/storage.ts";
import { InputOffset, ProducerId, type StreamId, type StreamLifecycle } from "../schema/index.ts";
import { ZERO_OFFSET, next } from "../offset/index.ts";
import { contentTypeMatches } from "../policy/content-type-matcher.ts";
import { frameMessages } from "../policy/message-framer.ts";
import {
  rejectionToAppendError,
  validateProducer,
} from "../policy/producer-idempotency-service.ts";
import { expireIfNeeded } from "./expiry.ts";
import { streamSpan } from "./stream-span.ts";
import type { AppendOptions } from "./options.ts";
import {
  StreamNotFound,
  StreamGone,
  StreamClosed,
  OffsetMismatch,
  AppendConflict,
  StreamBusy,
  InvalidAppendRequest,
  type AppendError,
} from "./errors.ts";
import { AppendResult } from "./results.ts";
import { Operations } from "../storage/mutation.ts";

/**
 * Semantic replans before an append gives up with `StreamBusy`. With a row lock,
 * each round has one winner, so N parallel writers can need N replans.
 */
export const APPEND_REPLAN_LIMIT = 64;

const isInputOffset = Schema.is(InputOffset);

export const append = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  options: AppendOptions,
): Effect.fn.Return<AppendResult, AppendError | import("../fault.ts").StorageFault> {
  // These are semantic replans, not retries of an opaque write or its fault.
  for (let attempt = 0; attempt < APPEND_REPLAN_LIMIT; attempt++) {
    const found = yield* expireIfNeeded(storage, id);

    if (Option.isNone(found)) return yield* new StreamNotFound({ id });
    const record = found.value;

    if (record.lifecycle.softDeleted) return yield* new StreamGone({ id });
    const producer = options.producer;

    const saved = producer
      ? yield* storage.producer(id, ProducerId.make(producer.producerId))
      : Option.none();

    const validation = producer
      ? validateProducer(Option.getOrUndefined(saved), producer.producerEpoch, producer.producerSeq)
      : undefined;

    // A retried acknowledged tuple wins even over a stale or malformed expected offset.
    if (validation && Predicate.isTagged(validation, "Duplicate"))
      return AppendResult.Duplicate({
        offset: record.currentOffset,
        producerEpoch: validation.epoch,
        producerSeq: validation.lastSeq,
        closed: record.lifecycle.closed,
      });

    if (validation && !Predicate.isTagged(validation, "Accepted"))
      return yield* rejectionToAppendError(validation, id);
    const wantClose = options.close === true;
    const closeOnly = wantClose && options.data.byteLength === 0;

    // One append rule for every transport: a write carries at least one message, or
    // it closes the stream with no body. The HTTP edge answers these shapes with 400.
    if (options.data.byteLength === 0 && !closeOnly)
      return yield* new InvalidAppendRequest({ id, message: "Empty append" });

    // "now" names no fixed position, so it cannot be a precondition. The types exclude it.
    if (options.expectedOffset !== undefined && !isInputOffset(options.expectedOffset))
      return yield* new InvalidAppendRequest({ id, message: "Invalid expected offset" });

    if (closeOnly && record.lifecycle.closed)
      return AppendResult.Appended({ offset: record.currentOffset, closed: true });

    if (record.lifecycle.closed)
      return yield* new StreamClosed({ id, offset: record.currentOffset });

    if (!closeOnly && !contentTypeMatches(record.config.contentType, options.contentType))
      return yield* new AppendConflict({
        id,
        reason: "content-type",
        message: "Content-Type mismatch",
      });

    if (
      !closeOnly &&
      options.seq &&
      record.lifecycle.lastSeq &&
      options.seq <= record.lifecycle.lastSeq
    )
      return yield* new AppendConflict({ id, reason: "sequence", message: "Sequence conflict" });

    // The tail never moves back, so "-1" matches only a stream that nothing was appended to.
    if (
      options.expectedOffset !== undefined &&
      (options.expectedOffset === "-1" ? ZERO_OFFSET : options.expectedOffset) !==
        record.currentOffset
    )
      return yield* new OffsetMismatch({
        id,
        expected: options.expectedOffset,
        actual: record.currentOffset,
      });
    const now = yield* Clock.currentTimeMillis;
    let offset = record.currentOffset;

    const messages = Array.map(
      closeOnly ? [] : frameMessages(options.data, record.config.contentType),
      (data) => ({ data, offset: (offset = next(offset)), timestamp: now }),
    );

    // A JSON body can carry no message without being empty: `[]` is not an append.
    if (messages.length === 0 && !closeOnly)
      return yield* new InvalidAppendRequest({ id, message: "Empty append" });
    const lifecycle: { -readonly [K in keyof StreamLifecycle]?: StreamLifecycle[K] } = {};

    if (options.seq) lifecycle.lastSeq = options.seq;

    if (wantClose) {
      lifecycle.closed = true;
      lifecycle.closedAt = now;
    }

    if (record.config.ttlSeconds !== undefined)
      lifecycle.expiresAtMs = now + record.config.ttlSeconds * 1000;

    const accepted =
      validation && Predicate.isTagged(validation, "Accepted") ? validation : undefined;

    const operation = Operations.Append({
      streamId: id,
      messages,
      patch: { currentOffset: offset, lifecycle },
      expectedOffset: record.currentOffset,
      expectedClosed: false,
    });

    const withProducer =
      producer && accepted
        ? Operations.Append({
            ...operation,
            producer: {
              producerId: ProducerId.make(producer.producerId),
              expected: saved,
              next: accepted.proposedState,
            },
          })
        : operation;

    const applied = yield* storage.mutate({ operations: [withProducer] }).pipe(
      Effect.uninterruptible,
      Effect.as(true),
      Effect.catchTag("MutationRejected", () => Effect.succeed(false)),
    );

    if (applied)
      return AppendResult.Appended({
        offset,
        closed: wantClose,
        producerEpoch: accepted?.proposedState.epoch,
        producerSeq: accepted?.proposedState.lastSeq,
      });
  }

  return yield* new StreamBusy({ id });
}, streamSpan("Protocol.append"));
