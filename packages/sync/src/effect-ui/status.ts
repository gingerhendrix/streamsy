import { Query } from "@effect/ui";
import { Effect, Schema } from "effect";
import { Engine } from "../engine.ts";
import { Failure } from "../failure.ts";

const StatusValue = Schema.Struct({
  online: Schema.Boolean,
  streams: Schema.Array(
    Schema.Struct({ id: Schema.String, offset: Schema.String, caughtUp: Schema.Boolean }),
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

export class Status extends Query.Service<Status>()("@streamsy/sync/effect-ui/Status", {
  args: {},
  success: StatusValue,
  error: Schema.Never,
  staleTime: "Infinity",
}) {
  static readonly layer = this.toLayer(Effect.map(Engine, (engine) => () => engine.status));
}
