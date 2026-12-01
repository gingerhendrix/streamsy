import { Array, Data, Result } from "effect";
/** Fork-side validation and plan building. */

import { Operations, type Operation } from "../storage/mutation.ts";
import type { CreateOptions } from "./options.ts";
import {
  ForkSourceNotFound,
  CreateConflict,
  InvalidForkRequest,
  type CreateError,
} from "../protocol/errors.ts";
import { CreateResult } from "../protocol/results.ts";
import {
  StreamsyOffset,
  type StoredMessage,
  type StreamId,
  type StreamRecord,
} from "../schema/index.ts";

interface Clock {
  now(): number;
}

import { contentTypeMatches } from "./content-type-matcher.ts";
import { frameCreateMessages } from "./create-validation.ts";
import { next, compare as compareOffsets, isStreamsyOffset, ZERO_OFFSET } from "../offset/index.ts";

export interface ForkDescriptor {
  forkedFrom: StreamId;
  forkOffset: StreamsyOffset;
  forkSubOffset?: number;
}

export interface ForkExpiryOptions {
  ttlSeconds?: number;
  expiresAt?: string;
}

export type ForkBuildResult = Data.TaggedEnum<{
  Rejected: { readonly error: CreateError };
  Fork: {
    readonly plan: Extract<Operation, { _tag: "Create" }>;
    readonly toResult: (record: StreamRecord) => CreateResult;
  };
}>;

export const ForkBuildResult = Data.taggedEnum<ForkBuildResult>();

/** The partial-message prefix addressed by `forkSubOffset`, or why it is invalid. */
type ForkPrefix = Data.TaggedEnum<{
  Prefix: { readonly messages: Uint8Array[] };
  Invalid: { readonly errorMessage: string };
}>;

const ForkPrefix = Data.taggedEnum<ForkPrefix>();

export interface ForkPlanBuilderDeps {
  clock: Clock;
  newRecord(
    streamId: StreamId,
    contentType: string,
    options: CreateOptions,
    fork: ForkDescriptor,
  ): StreamRecord;
}

export function resolveForkExpiry(opts: CreateOptions, source: StreamRecord): ForkExpiryOptions {
  if (opts.ttlSeconds !== undefined) return { ttlSeconds: opts.ttlSeconds };

  if (opts.expiresAt) return { expiresAt: opts.expiresAt };

  if (source.config.ttlSeconds !== undefined) return { ttlSeconds: source.config.ttlSeconds };

  if (source.config.expiresAt) return { expiresAt: source.config.expiresAt };

  return {};
}

export class ForkPlanBuilder {
  constructor(private deps: ForkPlanBuilderDeps) {}

  build(
    targetId: StreamId,
    sourcePath: StreamId,
    source: StreamRecord | null,
    options: CreateOptions,
    /**
     * Source messages strictly after `forkOffset`, in offset order. Required to
     * materialize a sub-offset prefix; the caller reads them through the fork
     * chain so chained forks compose. Omit when no sub-offset is requested.
     */
    sourceTail?: StoredMessage[],
  ): ForkBuildResult {
    if (!source)
      return ForkBuildResult.Rejected({
        error: new ForkSourceNotFound({ id: targetId, source: sourcePath }),
      });

    if (source.lifecycle.softDeleted) {
      return ForkBuildResult.Rejected({
        error: new CreateConflict({
          id: targetId,
          reason: "fork-source-soft-deleted",
          message: `Source stream is soft-deleted: ${sourcePath}`,
        }),
      });
    }

    const forkOffset = options.forkOffset ?? source.currentOffset;

    if (!isStreamsyOffset(forkOffset)) {
      return ForkBuildResult.Rejected({
        error: new InvalidForkRequest({
          id: targetId,
          message: "Invalid Stream-Fork-Offset format",
        }),
      });
    }

    if (
      compareOffsets(forkOffset, ZERO_OFFSET) < 0 ||
      compareOffsets(forkOffset, source.currentOffset) > 0
    ) {
      return ForkBuildResult.Rejected({
        error: new InvalidForkRequest({
          id: targetId,
          message: "Stream-Fork-Offset exceeds source tail",
        }),
      });
    }

    let contentType = options.contentType;

    if (!contentType || contentType.trim() === "") contentType = source.config.contentType;
    else if (!contentTypeMatches(contentType, source.config.contentType)) {
      return ForkBuildResult.Rejected({
        error: new CreateConflict({
          id: targetId,
          reason: "fork-content-type",
          message: "Fork Content-Type does not match source",
        }),
      });
    }

    const subOffset = options.forkSubOffset;
    const prefix = this.materializePrefix(subOffset, contentType, sourceTail);

    if (ForkPrefix.$is("Invalid")(prefix)) {
      return ForkBuildResult.Rejected({
        error: new InvalidForkRequest({ id: targetId, message: prefix.errorMessage }),
      });
    }

    const expiry = resolveForkExpiry(options, source);

    const fork: ForkDescriptor = {
      forkedFrom: sourcePath,
      forkOffset: StreamsyOffset.make(forkOffset),
    };

    if (subOffset !== undefined && subOffset > 0) fork.forkSubOffset = subOffset;
    const baseRecord = this.deps.newRecord(targetId, contentType, { ...options, ...expiry }, fork);

    const framed = frameCreateMessages(targetId, options.initialData, contentType);

    if (Result.isFailure(framed))
      return ForkBuildResult.Rejected({
        error: new InvalidForkRequest({ id: targetId, message: framed.failure.message }),
      });

    const initialMessages = this.initialMessages(
      [...prefix.messages, ...framed.success],
      baseRecord.currentOffset,
    );

    const child = this.withInitialTail(baseRecord, initialMessages);

    const plan = Operations.Create({
      record: child,
      initialMessages,
      forkSource: { id: sourcePath, liveAtOffset: StreamsyOffset.make(forkOffset) },
    });

    return ForkBuildResult.Fork({
      plan,
      toResult: (record) =>
        CreateResult.Created({
          nextOffset: record.currentOffset,
          contentType,
          closed: record.lifecycle.closed,
        }),
    });
  }

  /**
   * Materialize the partial-message prefix addressed by `forkSubOffset` from the
   * source messages that follow `forkOffset`. `0`/absent yields no prefix. For
   * JSON the sub-offset counts whole flattened messages; for binary/text it
   * counts bytes within the single next source message. Overshoot or an empty
   * source is a 400.
   */
  private materializePrefix(
    subOffset: number | undefined,
    contentType: string,
    sourceTail: StoredMessage[] | undefined,
  ): ForkPrefix {
    if (subOffset === undefined || subOffset === 0) return ForkPrefix.Prefix({ messages: [] });
    const tail = sourceTail ?? [];

    if (contentType.toLowerCase().startsWith("application/json")) {
      if (subOffset > tail.length)
        return ForkPrefix.Invalid({
          errorMessage: "Stream-Fork-Sub-Offset exceeds source message count",
        });

      return ForkPrefix.Prefix({ messages: Array.map(tail.slice(0, subOffset), (m) => m.data) });
    }

    const first = tail[0];

    if (!first)
      return ForkPrefix.Invalid({
        errorMessage: "Stream-Fork-Sub-Offset has no source message to fork",
      });

    if (subOffset > first.data.byteLength)
      return ForkPrefix.Invalid({
        errorMessage: "Stream-Fork-Sub-Offset exceeds source message length",
      });

    return ForkPrefix.Prefix({ messages: [first.data.subarray(0, subOffset)] });
  }

  private initialMessages(framed: Uint8Array[], previousOffset: StreamsyOffset): StoredMessage[] {
    let offset = previousOffset;
    const now = this.deps.clock.now();

    return Array.map(framed, (data) => {
      offset = next(offset);

      return { data, offset, timestamp: now };
    });
  }

  private withInitialTail(record: StreamRecord, initialMessages: StoredMessage[]): StreamRecord {
    const lastMessage = initialMessages[initialMessages.length - 1];

    return {
      id: record.id,
      config: record.config,
      lifecycle: record.lifecycle,
      currentOffset: lastMessage?.offset ?? record.currentOffset,
    };
  }
}
