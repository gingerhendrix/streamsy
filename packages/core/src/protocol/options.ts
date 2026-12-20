import type { Stream } from "effect";
import type { InputOffset, Offset, StoredMessage } from "../schema/index.ts";
import type { HeadMessage } from "../storage/mutation.ts";

export type { CreateOptions } from "../policy/options.ts";

/**
 * Where a read starts: `-1` for the start of the stream, `now` for its current tail, or an
 * `Offset` that an earlier read or write returned.
 */
export type StartOffset = "-1" | "now" | Offset;

export interface ProducerOptions {
  readonly producerId: string;
  readonly producerEpoch: number;
  readonly producerSeq: number;
}

export interface AppendOptions {
  readonly data: Uint8Array;
  readonly contentType: string;
  readonly seq?: string;
  readonly producer?: ProducerOptions;
  readonly close?: boolean;
  /**
   * Optimistic-concurrency precondition: append only if the stream's tail
   * offset still equals this offset. `"-1"` means "append only if nothing was
   * ever appended". On mismatch the append fails with `OffsetMismatch`
   * carrying the actual tail, and no state (messages, close flag, producer
   * state) is changed. Streamsy extension to the Durable Streams protocol.
   */
  readonly expectedOffset?: InputOffset;
}

export interface TrimOptions {
  /**
   * Remove the messages at or below this offset. It must be the offset of a message: a tail, a
   * read cursor or an item offset that Streamsy returned. A reader below it then gets
   * `OffsetGone`, after a trim and after a compact alike.
   */
  readonly through: Offset;
}

/** Options of `Writer.replace`, which the custom compact of a typed handle uses. */
export interface ReplaceOptions<E, E2, R> extends TrimOptions {
  /**
   * Gets the stored messages at or below `through`, oldest first, and returns the messages to
   * store in their place. A `Copy` names one of the messages that it got. A `Write` holds the
   * bytes of one stored message. It can run more than once, so it must have no side effects.
   */
  readonly replace: (
    messages: Stream.Stream<StoredMessage, E>,
  ) => Stream.Stream<HeadMessage, E2, R>;
}

/** Append options for a typed address. The address supplies the body and its content type. */
export type AppendCallOptions = Omit<AppendOptions, "data" | "contentType">;

export interface ReadOptions {
  readonly offset?: StartOffset;
  /**
   * Whether this read renews a sliding TTL (`ttlSeconds`). Defaults to `true`, as the Durable
   * Streams protocol asks. Pass `false` to observe a stream without extending its life: the
   * read then commits no renewal. A stream whose expiry has already passed is still deleted.
   * Projections read their inputs this way. Over HTTP the option is the `Stream-Touch: false`
   * request header, a Streamsy extension.
   */
  readonly touch?: boolean;
}

/**
 * Options for one transport-neutral read/wait operation. `readNext` returns
 * available messages immediately or waits once for a stream change, timeout,
 * or cancellation. HTTP live modes decide whether to invoke it once or repeat
 * it; they are intentionally not part of this protocol contract.
 */
export interface ReadNextOptions {
  readonly offset: StartOffset;
  readonly cursor?: string;
  /**
   * Whether this read renews a sliding TTL (`ttlSeconds`). Defaults to `true`, as the Durable
   * Streams protocol asks. Pass `false` to observe a stream without extending its life: the
   * read then commits no renewal. A stream whose expiry has already passed is still deleted.
   * Projections read their inputs this way. Over HTTP the option is the `Stream-Touch: false`
   * request header, a Streamsy extension.
   */
  readonly touch?: boolean;
}
