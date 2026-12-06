import type { InputOffset } from "@streamsy/core";
import type { ViewDataFault } from "@streamsy/views";
import type { MutationOutcomeUnknown, SyncStreamFault } from "./errors.ts";

export interface StreamStatus {
  readonly id: string;
  /** `"-1"` until the replica has read its stream. */
  readonly offset: InputOffset;
  readonly caughtUp: boolean;
}

export interface PendingStatus {
  readonly txid: string;
  readonly mutation: string;
  readonly state: "sending" | "sent" | "unknown";
  /** Time since the transaction started, in milliseconds. */
  readonly age: number;
}

/** A failure that the engine recorded in `Status.lastFailure`. */
export interface FailureRecord {
  /** The `seq` of the commit that recorded it. A larger `seq` is a newer failure. */
  readonly seq: number;
  /** Epoch milliseconds. */
  readonly at: number;
  readonly error: SyncStreamFault | MutationOutcomeUnknown | ViewDataFault;
  /** The query name, for a `ViewDataFault`. */
  readonly query: string | undefined;
}

export interface Status {
  readonly online: boolean;
  readonly streams: ReadonlyArray<StreamStatus>;
  readonly pending: ReadonlyArray<PendingStatus>;
  /** The newest recorded failure. Never cleared. */
  readonly lastFailure: FailureRecord | undefined;
}
