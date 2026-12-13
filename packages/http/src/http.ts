import { Array, Effect, Option, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import type { Streamsy } from "@streamsy/core";
import { bindDeclaration, type Bindable } from "@streamsy/core/internal";
import { StreamsReader, type StreamRoute } from "@streamsy/core/protocol";
import { canonicalJson, valueEtag, type CanonicalValue } from "./canonical.ts";
import { read as readId, type ReadOptions } from "./protocol/read-program.ts";
import { protocolResponse } from "./protocol/protocol-response.ts";
import { securityHeaders } from "./protocol/security-headers.ts";
import { discardRequestBody } from "./protocol/request-body-discard.ts";
import { InvalidParams } from "./errors.ts";

export { InvalidParams } from "./errors.ts";

export { serve, teardown, type ServeOptions } from "./host.ts";

export { routes, type RoutesOptions, type Access } from "./protocol/routes.ts";

export type { ReadOptions } from "./protocol/read-program.ts";

export { securityHeaders } from "./protocol/security-headers.ts";

type Names<S extends string> = S extends `${string}:${infer N}/${infer Tail}`
  ? N | Names<Tail>
  : S extends `${string}:${infer N}`
    ? N
    : never;

type ExactPath<Path extends string, P> = `/${string}` extends Path
  ? unknown
  : [Exclude<Names<Path>, keyof P>, Exclude<keyof P, Names<Path>>] extends [never, never]
    ? unknown
    : never;

/** Decode the matched route's parameters with the stream's codecs. */
export const params = Effect.fn("Http.params")(function* <P>(declaration: {
  readonly paramSchema: StreamRoute.PathSchema<P>;
}) {
  const { route: matchedRoute } = yield* HttpRouter.RouteContext;

  return yield* HttpRouter.schemaPathParams(declaration.paramSchema).pipe(
    Effect.mapError(
      () =>
        new InvalidParams({
          route: matchedRoute.path,
          parameter: "params",
          detail: "Invalid path parameters",
        }),
    ),
  );
});

/** Own every method at this path, including beneath protocol wildcard routes. */
export function get<E, R>(
  path: HttpRouter.PathInput,
  handler: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
) {
  return HttpRouter.add(
    "*",
    path,
    Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      request.method === "GET" || request.method === "HEAD"
        ? handler
        : // The body is unread here. Consume it so the host can keep the connection.
          discardRequestBody(request).pipe(
            Effect.as(
              HttpServerResponse.empty({
                status: 405,
                headers: { ...securityHeaders, allow: "GET, HEAD" },
              }),
            ),
          ),
    ),
  );
}

/** Mount one declared stream at a path. A singleton stream mounts at a path without params. */
export function mount<P, A, K, RD, RE, const Path extends `/${string}`>(
  declaration: {
    readonly paramSchema: StreamRoute.PathSchema<P>;
  } & Bindable<P, Streamsy.Address<A, K, RD, RE>>,
  path: Path & ExactPath<Path, NoInfer<P>>,
  options?: ReadOptions,
) {
  return get(
    path,
    Effect.gen(function* () {
      const p = yield* params(declaration);

      const address = yield* Effect.try({
        try: () => bindDeclaration(declaration, p),
        catch: () =>
          new InvalidParams({
            route: path,
            parameter: "params",
            detail: "Parameters cannot form a canonical stream id",
          }),
      });

      return yield* read(address, options);
    }),
  );
}

/**
 * Answer the request with one resolved stream, as the Durable Streams routes
 * answer a read of its id: catch-up reads, long polls, SSE and HEAD. An absent
 * stream answers 404, a removed one 410, an invalid offset 400 and a storage
 * fault 500. A Durable State stream's stored controls pass through in order.
 */
export const read = Effect.fn("Http.read")(function* <A, K, RD, RE>(
  address: Streamsy.Address<A, K, RD, RE>,
  options: ReadOptions = {},
) {
  const service = yield* address.stream;

  return yield* protocolResponse(
    readId(address.id, options).pipe(Effect.provideService(StreamsReader, service.wire)),
  );
});

export interface ValueOptions {
  readonly cache?: {
    readonly visibility: "private" | "public";
    readonly maxAgeSeconds: number;
    readonly mustRevalidate: boolean;
  };
}

/** `canonicalJson` rejects a non-finite number that the value's schema encoded. */
class NonFiniteJson extends Schema.TaggedError<NonFiniteJson, { readonly brand: unique symbol }>()(
  "NonFiniteJson",
  { message: Schema.String },
) {}

/** Canonical JSON response for any computation, including mapped projection state. */
export const value = Effect.fn("Http.value")(function* <A, I extends CanonicalValue, E, R, RE>(
  schema: Schema.Codec<A, I, never, RE>,
  compute: Effect.Effect<A, E, R>,
  options: ValueOptions = {},
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const cache = options.cache ?? { visibility: "private", maxAgeSeconds: 0, mustRevalidate: true };
  const cacheControl = `${cache.visibility}, max-age=${cache.maxAgeSeconds}${cache.mustRevalidate ? ", must-revalidate" : ""}`;

  const computed = yield* compute;

  // An encode failure is a server bug, so it answers 500 and keeps the error channel for `compute`.
  const encoded = yield* Schema.encodeEffect(schema)(computed).pipe(
    Effect.flatMap((wire) =>
      Effect.try({
        try: () => canonicalJson(wire),
        catch: () => new NonFiniteJson({ message: "Value cannot be encoded as finite JSON" }),
      }),
    ),
    Effect.option,
  );

  if (Option.isNone(encoded))
    return HttpServerResponse.text("Value cannot be encoded as finite JSON", {
      status: 500,
      headers: { ...securityHeaders, "cache-control": "no-store" },
    });
  const canonical = encoded.value;
  const etag = valueEtag(canonical);
  const responseHeaders = { ...securityHeaders, "cache-control": cacheControl, etag };

  const ifNoneMatch = request.headers["if-none-match"];

  const conditional =
    ifNoneMatch !== undefined &&
    Array.some(
      ifNoneMatch.split(","),
      (tag) => tag.trim() === "*" || tag.trim().replace(/^W\//, "") === etag,
    );

  if (conditional) return HttpServerResponse.empty({ status: 304, headers: responseHeaders });

  return HttpServerResponse.text(request.method === "HEAD" ? "" : canonical, {
    headers: { ...responseHeaders, "content-type": "application/json" },
  });
});
