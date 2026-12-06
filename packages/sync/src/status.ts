import type { InputOffset } from "@streamsy/core";
import type { ViewDataFault } from "@streamsy/views";
import type { MutationOutcomeUnknown, MutationUnconfirmed, SyncStreamFault } from "./errors.ts";

export interface StreamStatus {
  readonly id: string;
  /** `"-1"` until the replica has read its stream. */
  readonly offset: InputOffset;
  /** True once the replica has read its stream to the end. A closed stream is caught up. */
  readonly caughtUp: boolean;
  /** False while this stream's follower retries a read. */
  readonly online: boolean;
  /** The stream is closed and the replica holds its final rows. */
  readonly closed: boolean;
  /**
   * Set when the follower ended with an error. The next `entry` for this stream opens a new
   * replica. A follower that ended with a defect leaves it `undefined`.
   */
  readonly failure: SyncStreamFault | undefined;
}

export interface PendingStatus {
  readonly txid: string;
  readonly mutation: string;
  readonly state: "sending" | "sent" | "unknown";
  /** Epoch milliseconds when `mutate` started. Fixed, so a status changes only when the engine commits. */
  readonly startedAt: number;
  /** Epoch milliseconds of the server's answer. */
  readonly sentAt: number | undefined;
}

/** A failure that the engine recorded in `Status.lastFailure`. */
export interface FailureRecord {
  /** The `seq` of the commit that recorded it. A larger `seq` is a newer failure. */
  readonly seq: number;
  /** Epoch milliseconds. */
  readonly at: number;
  readonly error: SyncStreamFault | MutationOutcomeUnknown | MutationUnconfirmed | ViewDataFault;
  /** The query name, for a `ViewDataFault`. */
  readonly query: string | undefined;
}

export interface Status {
  /** True when every stream is online. */
  readonly online: boolean;
  readonly streams: ReadonlyArray<StreamStatus>;
  readonly pending: ReadonlyArray<PendingStatus>;
  /** The newest recorded failure. Never cleared. */
  readonly lastFailure: FailureRecord | undefined;
}
