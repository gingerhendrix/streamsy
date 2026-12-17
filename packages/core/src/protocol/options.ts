import type { Offset } from "../schema/index.ts";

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
   * offset still equals this offset. On mismatch the append fails with a
   * `conflict`/`expected-offset` result carrying the actual tail, and no
   * state (messages, close flag, producer state) is changed. `ZERO_OFFSET`
   * means "append only if the stream is still empty". Streamsy extension to
   * the Durable Streams protocol.
   */
  readonly expectedOffset?: Offset;
}

export interface TrimOptions {
  /**
   * Remove the messages at or below this offset. It must be the offset of a message: a tail, a
   * read cursor or an item offset that Streamsy returned.
   */
  readonly through: Offset;
}

/** Append options for a typed address. The address supplies the body and its content type. */
export type AppendCallOptions = Omit<AppendOptions, "data" | "contentType">;

export interface ReadOptions {
  readonly offset?: StartOffset;
  /**
   * Whether this read renews a sliding TTL (`ttlSeconds`). Defaults to `true`, as the Durable
   * Streams protocol asks. Pass `false` to observe a stream without extending its life: the
   * read then commits nothing. Projections read their inputs this way. Over HTTP the option is
   * the `Stream-Touch: false` request header, a Streamsy extension.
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
   * read then commits nothing. Projections read their inputs this way. Over HTTP the option is
   * the `Stream-Touch: false` request header, a Streamsy extension.
   */
  readonly touch?: boolean;
}
