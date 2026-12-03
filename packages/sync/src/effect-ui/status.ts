import { Query } from "effect/ui";
import { Offset } from "@streamsy/core";
import { Effect, Schema, Stream } from "effect";
import { Engine } from "../engine.ts";
import { Failure } from "../failure.ts";
import { cacheFailure } from "./failure.ts";

const StatusValue = Schema.Struct({
  online: Schema.Boolean,
  streams: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      offset: Schema.Union([Schema.Literal("-1"), Offset]),
      caughtUp: Schema.Boolean,
    }),
  ),
  pending: Schema.Array(
    Schema.Struct({
      txid: Schema.String,
      mutation: Schema.String,
      state: Schema.Literals(["sending", "sent", "unknown"]),
      age: Schema.Finite,
    }),
  ),
  lastFailure: Schema.UndefinedOr(Failure),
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
          : { ...status, lastFailure: cacheFailure(status.lastFailure) },
      );

      return () =>
        Stream.concat(Stream.fromEffect(read), engine.commits.pipe(Stream.mapEffect(() => read)));
    }),
  );
}
