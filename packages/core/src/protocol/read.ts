// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Array, Clock, Effect, Option, Random, Stream } from "effect";
import type { StorageFault } from "../fault.ts";
import type { StreamId, StreamRecord } from "../schema/index.ts";
import { StreamsyOffset } from "../schema/index.ts";
import { ZERO_OFFSET, isStreamsyOffset, trimmedThrough } from "../offset/index.ts";
import type { StorageShape } from "../storage/storage.ts";
import { attachOffsets, keepHorizon } from "../internal/read-offsets.ts";
import { streamSpan } from "./stream-span.ts";
import { generateCursor } from "../policy/cursor-generator.ts";
import { expireIfNeeded, touch } from "./expiry.ts";
import {
  InvalidReadRequest,
  OffsetGone,
  StreamNotFound,
  StreamGone,
  type HeadError,
  type ReadError,
  type ReadNextError,
} from "./errors.ts";
import type { HeadResult, ReadResult, ReadNextResult } from "./results.ts";
import type { ReadOptions, ReadNextOptions, StartOffset } from "./options.ts";

export const head = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
): Effect.fn.Return<HeadResult, HeadError | StorageFault> {
  const found = yield* expireIfNeeded(storage, id);

  if (Option.isNone(found)) return yield* new StreamNotFound({ id });
  const record = found.value;

  if (record.lifecycle.softDeleted) return yield* new StreamGone({ id });

  return {
    contentType: record.config.contentType,
    offset: record.currentOffset,
    ttlSeconds: record.config.ttlSeconds,
    expiresAt: record.config.expiresAt,
    closed: record.lifecycle.closed,
  };
}, streamSpan("Protocol.head"));

const validateOffset = (id: StreamId, offset: string | undefined) =>
  offset === undefined || offset === "-1" || offset === "now" || isStreamsyOffset(offset)
    ? Effect.void
    : Effect.fail(new InvalidReadRequest({ id, message: "Invalid offset format" }));

/** Where a read starts in the stream of one record. */
interface Start {
  /** The messages after this offset. Absent for a read from the start. */
  readonly after: StreamsyOffset | undefined;
  /** Whether the caller named the offset, so that a trim past it is an error. */
  readonly named: boolean;
}

const startOf = (record: StreamRecord, offset: StartOffset | undefined): Start =>
  offset === undefined || offset === "-1"
    ? { after: undefined, named: false }
    : offset === "now"
      ? { after: record.currentOffset, named: false }
      : { after: StreamsyOffset.make(offset), named: true };

interface Page {
  readonly record: StreamRecord;
  readonly after: StreamsyOffset | undefined;
  readonly result: ReadResult;
}

/** Whether a trim, a compact after one, or a delete committed between two reads of a record. */
const isReplaced = (before: StreamRecord, after: Option.Option<StreamRecord>): boolean =>
  Option.isNone(after) ||
  after.value.lifecycle.softDeleted ||
  after.value.config.createdAt !== before.config.createdAt ||
  // A tail never moves back, so this is another stream with the same id and time.
  after.value.currentOffset < before.currentOffset ||
  after.value.horizon !== before.horizon;

/**
 * Read the messages after `start`, and then the record again. The messages are whole only when
 * the trim point is the same on both sides of them. If it is not, the page is read again, so a
 * trim that commits meanwhile gives `OffsetGone` or the messages that are left, and never a gap.
 * Each extra round needs another trim or delete.
 */
const readPage = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  start: (record: StreamRecord) => Start,
  { touch: renew, limit }: { readonly touch: boolean | undefined; readonly limit?: number },
): Effect.fn.Return<Page, ReadError | StorageFault> {
  while (true) {
    const found = yield* expireIfNeeded(storage, id);

    if (Option.isNone(found)) return yield* new StreamNotFound({ id });
    const record = found.value;

    if (record.lifecycle.softDeleted) return yield* new StreamGone({ id });
    const { after, named } = start(record);

    if (renew !== false) yield* touch(storage, record);
    const messages = yield* storage.messages(id, { after, limit });

    if (isReplaced(record, yield* storage.record(id))) continue;
    const { horizon } = record;

    if (named && after !== undefined && horizon !== undefined && after < horizon)
      return yield* new OffsetGone({ id, offset: after, earliest: horizon });

    const nextOffset = messages.at(-1)?.offset ?? record.currentOffset;
    const upToDate = nextOffset === record.currentOffset;

    return {
      record,
      after,
      result: attachOffsets(
        {
          contentType: record.config.contentType,
          messages: Array.map(messages, (message) => ({ data: message.data })),
          nextOffset,
          upToDate,
          closed: record.lifecycle.closed && upToDate,
        },
        Array.map(messages, (message) => message.offset),
        horizon,
      ),
    };
  }
});

export const read = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  options: ReadOptions = {},
  readLimit = 1000,
): Effect.fn.Return<ReadResult, ReadError | StorageFault> {
  yield* validateOffset(id, options.offset);

  const { result } = yield* readPage(storage, id, (record) => startOf(record, options.offset), {
    touch: options.touch,
    limit: readLimit,
  });

  return result;
}, streamSpan("Protocol.read"));

function liveResult({ after, record, result }: Page) {
  // A storage observer can report the tail before a subsequent message read exposes it. Keep the
  // cursor behind invisible data so a later read repairs it. Without a cursor, that is the end
  // of the last trim, or the zero offset.
  const behind =
    after ?? (record.horizon === undefined ? ZERO_OFFSET : trimmedThrough(record.horizon));

  const nextOffset =
    result.messages.length === 0 && behind < record.currentOffset ? behind : result.nextOffset;

  return {
    ...result,
    nextOffset,
    upToDate: true,
    closed: record.lifecycle.closed && nextOffset === record.currentOffset,
  };
}

export const readNext = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  options: ReadNextOptions,
  timeoutMs: number,
): Effect.fn.Return<ReadNextResult, ReadNextError | StorageFault> {
  yield* validateOffset(id, options.offset);

  const initial = yield* readPage(storage, id, (record) => startOf(record, options.offset), {
    touch: options.touch,
  });

  const { record } = initial;

  const cursor = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const random = yield* Random.next;

    // Preserve the ported cursor's lenient parseInt semantics, including malformed input.
    return generateCursor({ now: () => now }, options.cursor, () => random);
  });

  // A read from the start keeps the trim point, so an HTTP ETag can change with a trim.
  if (initial.result.messages.length > 0 || record.lifecycle.closed)
    return keepHorizon(
      {
        ...initial.result,
        upToDate: true,
        timedOut: initial.result.messages.length === 0,
        cursor: yield* cursor,
      },
      initial.result,
    );

  const waited = yield* storage.changes(id).pipe(
    Stream.filter(
      (value) =>
        !value.present ||
        value.currentOffset !== record.currentOffset ||
        value.closed !== record.lifecycle.closed ||
        value.softDeleted !== record.lifecycle.softDeleted,
    ),
    Stream.take(1),
    Stream.runCollect,
    Effect.timeoutOption(timeoutMs),
  );

  // The timeout and wake paths both consult authoritative state after subscription teardown.
  // A read from the start starts there again. A read from `now` goes on from the tail that it
  // parked at. The caller never saw that offset, so a trim past it moves the start forward.
  const latest = yield* readPage(
    storage,
    id,
    ({ horizon }) => {
      const { after } = initial;

      if (options.offset !== "now" || after === undefined || horizon === undefined)
        return { after, named: options.offset !== "now" };
      const end = trimmedThrough(horizon);

      return { after: after < end ? end : after, named: false };
    },
    { touch: options.touch },
  );

  return keepHorizon(
    {
      ...liveResult(latest),
      timedOut: latest.result.messages.length === 0 && Option.isNone(waited),
      cursor: yield* cursor,
    },
    latest.result,
  );
}, streamSpan("Protocol.readNext"));
