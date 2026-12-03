import { Effect } from "effect";
import { HttpServerRequest, HttpServerResponse } from "effect/http";
import { isProtocolError, type ProtocolError, type StreamsFault } from "@streamsy/core";
import * as Responses from "./responses.ts";
import { protocolErrorResponse } from "./protocol-error-response.ts";
import { securityHeaders } from "./security-headers.ts";

const failure = (error: ProtocolError) =>
  Effect.map(HttpServerRequest.HttpServerRequest, (request) =>
    protocolErrorResponse(error, { method: request.method }),
  );

/**
 * Answer a protocol program the way the Durable Streams routes answer it: a
 * protocol rejection becomes its status, a storage or transport fault becomes
 * 500, and every response carries the security headers. The error channel
 * closes.
 */
export function protocolResponse<R>(
  program: Effect.Effect<
    Response | HttpServerResponse.HttpServerResponse,
    StreamsFault | ProtocolError,
    R
  >,
) {
  return program.pipe(
    Effect.catchIf(isProtocolError, failure),
    Effect.catchTags({
      StorageFault: () => Effect.succeed(Responses.internalError()),
      TransportFault: () => Effect.succeed(Responses.internalError()),
    }),
    Effect.map((response) => {
      // Raw preserves the legacy Web response's byte and content-type conventions.
      const result = response instanceof Response ? Responses.fromWeb(response) : response;

      return HttpServerResponse.setHeaders(result, securityHeaders);
    }),
  );
}
