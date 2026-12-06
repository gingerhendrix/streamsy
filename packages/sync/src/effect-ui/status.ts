import { Query } from "effect/ui";
import { Offset } from "@streamsy/core";
import { ViewDataFault } from "@streamsy/views";
import { Effect, Schema, Stream } from "effect";
import { MutationOutcomeUnknown, MutationUnconfirmed, SyncStreamFault } from "../errors.ts";
import { Engine } from "../sync.ts";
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
      closed: Schema.Boolean,
    }),
  ),
  pending: Schema.Array(
    Schema.Struct({
      txid: Schema.String,
      mutation: Schema.String,
      state: Schema.Literals(["sending", "sent", "unknown"]),
      age: Schema.Finite,
      sentAt: Schema.UndefinedOr(Schema.Finite),
    }),
  ),
  lastFailure: Schema.UndefinedOr(FailureRecord),
});

export class Status extends Query.StreamService<Status>()("@streamsy/sync/effect-ui/Status", {
  success: StatusValue,
}) {
  /** The engine status now, then again after each commit. */
  static readonly layer = this.toLayer(
    Effect.map(Engine, (engine) => {
      const read = Effect.map(engine.status, (status) =>
        status.lastFailure === undefined
          ? status
          : {
              ...status,
              lastFailure: { ...status.lastFailure, error: byReference(status.lastFailure.error) },
            },
      );

      return () =>
        Stream.concat(Stream.fromEffect(read), engine.commits.pipe(Stream.mapEffect(() => read)));
    }),
  );
}
