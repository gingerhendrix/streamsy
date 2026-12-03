import type { Failure } from "./failure.ts";
import type { ReplicaOffset } from "./table.ts";

export interface StreamStatus {
  readonly id: string;
  /** `"-1"` until the replica has read its stream. */
  readonly offset: ReplicaOffset;
  readonly caughtUp: boolean;
}

export interface PendingStatus {
  readonly txid: string;
  readonly mutation: string;
  readonly state: "sending" | "sent" | "unknown";
  /** Time since the transaction started, in milliseconds. */
  readonly age: number;
}

export interface Status {
  readonly online: boolean;
  readonly streams: ReadonlyArray<StreamStatus>;
  readonly pending: ReadonlyArray<PendingStatus>;
  readonly lastFailure: Failure | undefined;
}
