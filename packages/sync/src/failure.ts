import { Schema } from "effect";

export class Failure extends Schema.TaggedError<Failure, { readonly brand: unique symbol }>()(
  "SyncFailure",
  {
    reason: Schema.String,
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {}
