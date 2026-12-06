import { Query } from "effect/ui";
import { Offset } from "@streamsy/core";
import { ViewDataFault } from "@streamsy/views";
import { Array, Effect, Schema, Stream } from "effect";
import { MutationOutcomeUnknown, MutationUnconfirmed, SyncStreamFault } from "../errors.ts";
import { Engine, type Status as SyncStatus } from "../sync.ts";
import { byReference } from "./errors.ts";

/** `Sync.FailureRecord`. */
const FailureRecord = Schema.Struct({
  seq: Schema.Int,
  at: Schema.Finite,
  error: Schema.Union([
    SyncStreamFault,
    MutationOutcomeUnknown,
    MutationUnconfirmed,
    ViewDataFault,
  ]),
  query: Schema.UndefinedOr(Schema.String),
});

const StatusValue = Schema.Struct({
  online: Schema.Boolean,
  streams: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      offset: Schema.Union([Schema.Literal("-1"), Offset]),
      caughtUp: Schema.Boolean,
      online: Schema.Boolean,
      closed: Schema.Boolean,
      failure: Schema.UndefinedOr(SyncStreamFault),
    }),
  ),
  pending: Schema.Array(
    Schema.Struct({
      txid: Schema.String,
      mutation: Schema.String,
      state: Schema.Literals(["sending", "sent", "unknown"]),
      startedAt: Schema.Finite,
      sentAt: Schema.UndefinedOr(Schema.Finite),
    }),
  ),
  lastFailure: Schema.UndefinedOr(FailureRecord),
});

/** Effect UI hashes the status, so each error in it compares by reference. */
const hashable = (status: SyncStatus): SyncStatus => ({
  ...status,
  streams: Array.map(status.streams, (stream) =>
    stream.failure === undefined ? stream : { ...stream, failure: byReference(stream.failure) },
  ),
  lastFailure:
    status.lastFailure === undefined
      ? undefined
      : { ...status.lastFailure, error: byReference(status.lastFailure.error) },
});

export class Status extends Query.StreamService<Status>()("@streamsy/sync/effect-ui/Status", {
  success: StatusValue,
}) {
  /** The engine status now, then each status that differs. */
  static readonly layer = this.toLayer(
    Effect.map(Engine, (engine) => () => engine.statusChanges.pipe(Stream.map(hashable))),
  );
}
