import { Effect, Schema } from "effect";
import { HttpServerRespondable, HttpServerResponse } from "effect/http";
import { securityHeaders } from "./protocol/security-headers.ts";

/** A path parameter the stream's codec rejects. Answers 400 with a JSON body. */
export class InvalidParams extends Schema.TaggedError<InvalidParams>()(
  "InvalidParams",
  {
    route: Schema.String,
    parameter: Schema.String,
    detail: Schema.String,
  },
  { httpApiStatus: 400 },
) {
  [HttpServerRespondable.symbol]() {
    return Effect.succeed(
      HttpServerResponse.jsonUnsafe(
        { _tag: this._tag, route: this.route, parameter: this.parameter, detail: this.detail },
        { status: 400, headers: { ...securityHeaders, "cache-control": "no-store" } },
      ),
    );
  }
}
