import {
  DecodeFault,
  type InvalidStreamParams,
  InvalidReadRequest,
  OffsetGone,
  isRetryableFault,
  NotSupported,
  StorageFault,
  StreamGone,
  StreamNotFound,
  TransportFault,
} from "@streamsy/core";
import type { ViewDataFault } from "@streamsy/views";
import { Array, Schema } from "effect";

/** The engine's scope closed. */
export class SyncClosed extends Schema.TaggedError<SyncClosed, { readonly brand: unique symbol }>()(
  "SyncClosed",
  {},
) {
  override get message(): string {
    return "The sync engine is closed";
  }

  /** A closed engine stays closed. */
  get isRetryable(): boolean {
    return false;
  }
}

/**
 * The core errors that end a follower: the members of `Streams.FollowFailure` and
 * `Streams.HeadFailure`. `test/public-types.test.ts` checks that the two sets are equal.
 */
export const StreamFaultReason = Schema.Union([
  StreamNotFound,
  StreamGone,
  InvalidReadRequest,
  OffsetGone,
  NotSupported,
  DecodeFault,
  StorageFault,
  TransportFault,
]);

export type StreamFaultReason = typeof StreamFaultReason.Type;

/** A follower ended with an error. `reason` is the core error that ended it. */
export class SyncStreamFault extends Schema.TaggedError<
  SyncStreamFault,
  { readonly brand: unique symbol }
>()("SyncStreamFault", {
  stream: Schema.String,
  reason: StreamFaultReason,
}) {
  override get message(): string {
    return `Stream ${this.stream} stopped: ${this.reason.message}`;
  }

  /** True when a retry schedule ran out on a fault that can succeed later. */
  get isRetryable(): boolean {
    return isRetryableFault(this.reason);
  }
}

/** `send` failed with an error that is not a refusal. The server may have applied the write. */
export class MutationOutcomeUnknown extends Schema.TaggedError<
  MutationOutcomeUnknown,
  { readonly brand: unique symbol }
>()("MutationOutcomeUnknown", {
  mutation: Schema.String,
  txid: Schema.String,
  attempts: Schema.Int,
  cause: Schema.Defect(),
}) {
  override get message(): string {
    const attempts = this.attempts === 1 ? "1 attempt" : `${this.attempts} attempts`;

    return `The outcome of mutation ${this.mutation} (txid ${this.txid}) is unknown after ${attempts}`;
  }

  /** The engine already retried as its policy allows. */
  get isRetryable(): boolean {
    return false;
  }
}

/** The server accepted the write. Its confirmation did not reach `streams` in time, or cannot. */
export class MutationUnconfirmed extends Schema.TaggedError<
  MutationUnconfirmed,
  { readonly brand: unique symbol }
>()("MutationUnconfirmed", {
  mutation: Schema.String,
  txid: Schema.String,
  streams: Schema.Array(Schema.String),
}) {
  override get message(): string {
    return (
      `Mutation ${this.mutation} (txid ${this.txid}) was accepted, ` +
      `but its confirmation did not reach ${Array.join(this.streams, ", ")}`
    );
  }

  /** The server accepted the write, so sending it again cannot help. */
  get isRetryable(): boolean {
    return false;
  }
}

/** The errors of `engine.entry`. */
export type EntryError = SyncClosed | InvalidStreamParams;

/** The errors of `EntryHandle.results`. */
export type ResultError = SyncClosed | SyncStreamFault | ViewDataFault;

/** The errors of `engine.mutate`, beside the mutation's refusal type. */
export type MutateError =
  | SyncClosed
  | InvalidStreamParams
  | SyncStreamFault
  | MutationOutcomeUnknown
  | MutationUnconfirmed;
