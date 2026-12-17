// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Array, Clock, Effect, Predicate, Option } from "effect";
import type { StorageFault } from "../fault.ts";
import type { StorageShape } from "../storage/storage.ts";
import { StreamId, type StreamConfig, type StreamRecord } from "../schema/index.ts";
import { ZERO_OFFSET, next, isStreamsyOffset, hasReplacedPrefix } from "../offset/index.ts";
import { configMatches } from "../policy/create-config-matcher.ts";
import { computeExpiresAtMs } from "../policy/expiry-policy.ts";
import { ForkPlanBuilder, type ForkDescriptor } from "../policy/fork-plan-builder.ts";
import { frameCreateMessages, validateCreateOptions } from "../policy/create-validation.ts";
import type { CreateOptions } from "./options.ts";
import { CreateConflict, ForkSourceNotFound, NotSupported, type CreateError } from "./errors.ts";
import { CreateResult } from "./results.ts";
import { Operations, type Operation } from "../storage/mutation.ts";
import { streamSpan } from "./stream-span.ts";
import { expireIfNeeded } from "./expiry.ts";

/** A fork would keep a lineage to messages that the next trim or compact removes. */
const replacedSource = (id: StreamId, source: StreamId) =>
  new CreateConflict({ id, message: `Source stream was trimmed or compacted: ${source}` });

type WritableConfig = { -readonly [K in keyof StreamConfig]: StreamConfig[K] };

function newRecord(
  id: StreamId,
  contentType: string,
  options: CreateOptions,
  now: number,
  fork?: ForkDescriptor,
): StreamRecord {
  const at = computeExpiresAtMs(options, now);
  const config: WritableConfig = { contentType, createdAt: now };

  if (options.ttlSeconds !== undefined) config.ttlSeconds = options.ttlSeconds;

  if (options.expiresAt !== undefined) config.expiresAt = options.expiresAt;

  const lifecycle: {
    closed: boolean;
    softDeleted: boolean;
    closedAt?: number;
    expiresAtMs?: number;
  } & Partial<ForkDescriptor> = { closed: options.closed === true, softDeleted: false, ...fork };

  if (options.closed) lifecycle.closedAt = now;

  if (at !== undefined) lifecycle.expiresAtMs = at;

  return { id, currentOffset: fork?.forkOffset ?? ZERO_OFFSET, config, lifecycle };
}

const existingResult = Effect.fn("Protocol.existingResult")(function* (
  record: StreamRecord,
  options: CreateOptions,
): Effect.fn.Return<CreateResult, CreateConflict> {
  if (record.lifecycle.softDeleted)
    return yield* new CreateConflict({
      id: record.id,
      reason: "soft-deleted",
      message: "Stream exists with different configuration",
    });

  if (!configMatches(record, options))
    return yield* new CreateConflict({
      id: record.id,
      reason: "config-mismatch",
      message: "Stream exists with different configuration",
    });

  return CreateResult.Exists({
    offset: record.currentOffset,
    contentType: record.config.contentType,
    closed: record.lifecycle.closed,
  });
});

export const create = Effect.fnUntraced(function* (
  storage: StorageShape,
  id: StreamId,
  input: CreateOptions = {},
): Effect.fn.Return<CreateResult, CreateError | StorageFault> {
  // One spelling from here on: the record keeps a real offset, and a repeated create compares it.
  const options = input.forkOffset === "-1" ? { ...input, forkOffset: ZERO_OFFSET } : input;

  yield* validateCreateOptions(id, options);

  // Capability refusal must not acquire records, read messages or attempt writes.
  if (options.forkedFrom !== undefined && storage.capabilities.fork === "none")
    return yield* new NotSupported({ id, feature: "fork" });
  const existing = yield* expireIfNeeded(storage, id);

  if (Option.isSome(existing)) return yield* existingResult(existing.value, options);
  const now = yield* Clock.currentTimeMillis;
  let plan: Extract<Operation, { _tag: "Create" }>;

  if (options.forkedFrom !== undefined) {
    const sourceId = StreamId.make(options.forkedFrom);
    const source = yield* expireIfNeeded(storage, sourceId);

    // Before the plan, which would report a fork point that the trim removed as invalid.
    if (
      Option.isSome(source) &&
      !source.value.lifecycle.softDeleted &&
      source.value.horizon !== undefined
    )
      return yield* replacedSource(id, sourceId);
    const after = options.forkOffset;

    const tail =
      options.forkSubOffset && after && isStreamsyOffset(after)
        ? [...(yield* storage.messages(sourceId, { after }))]
        : undefined;

    const builder = new ForkPlanBuilder({
      clock: { now: () => now },
      newRecord: (target, type, opts, fork) => newRecord(target, type, opts, now, fork),
    });

    const built = builder.build(id, sourceId, Option.getOrNull(source), options, tail);

    if (Predicate.isTagged(built, "Rejected")) return yield* built.error;
    plan = built.plan;

    if (storage.capabilities.fork === "copy") {
      const prefix = yield* storage.messages(sourceId, { until: plan.record.lifecycle.forkOffset });
      // Copy storage cannot check the source in the mutation. These reads come after the prefix,
      // so a trim or compact that commits between them is seen here.
      const [oldest] = yield* storage.messages(sourceId, { limit: 1 });
      const horizon = Option.getOrUndefined(yield* storage.record(sourceId))?.horizon;

      if (hasReplacedPrefix({ oldest: oldest?.offset, horizon }))
        return yield* replacedSource(id, sourceId);

      // The child keeps provenance for config idempotency; copy storage has no lineage edge.
      plan = Operations.Create({
        record: plan.record,
        initialMessages: [...prefix, ...plan.initialMessages],
      });
    }
  } else {
    const type = options.contentType ?? "application/octet-stream";
    const record = newRecord(id, type, options, now);
    let offset = record.currentOffset;

    const framed = yield* Effect.fromResult(frameCreateMessages(id, options.initialData, type));

    const initialMessages = Array.map(framed, (data) => ({
      data,
      offset: (offset = next(offset)),
      timestamp: now,
    }));

    plan = Operations.Create({
      record: {
        id: record.id,
        config: record.config,
        lifecycle: record.lifecycle,
        currentOffset: offset,
      },
      initialMessages,
    });
  }

  return yield* storage.mutate({ operations: [plan] }).pipe(
    Effect.uninterruptible,
    Effect.map((result): CreateResult => {
      const record = result.results[0].record;

      return CreateResult.Created({
        offset: record.currentOffset,
        contentType: record.config.contentType,
        closed: record.lifecycle.closed,
      });
    }),
    Effect.catchTag("MutationRejected", (rejection): Effect.Effect<CreateResult, CreateError> => {
      if (rejection.reason === "exists" && Option.isSome(rejection.record))
        return existingResult(rejection.record.value, options);

      // A fork can also meet a source that was removed after planning, or one that was trimmed
      // or compacted. A plain create cannot meet any other rejection.
      if (options.forkedFrom !== undefined && rejection.reason === "fork-source-gone")
        return Effect.fail(
          new ForkSourceNotFound({ id, source: StreamId.make(options.forkedFrom) }),
        );

      if (options.forkedFrom !== undefined && rejection.reason === "forked")
        return Effect.fail(replacedSource(id, StreamId.make(options.forkedFrom)));

      return Effect.die(new Error(`Unexpected create rejection: ${rejection.reason}`));
    }),
  );
}, streamSpan("Protocol.create"));
