import { Array, Effect, Order, Record, Schema } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import {
  type DurableState,
  type StreamAddress,
  type Streamsy,
  StreamsyOffset,
} from "@streamsy/core";
import { bindDeclaration, type Bindable } from "@streamsy/core/internal";
import { StreamsReader, type StreamRoute } from "@streamsy/core/protocol";
import * as Contract from "./canonical.ts";
import { read as readStream, type ReadOptions } from "./protocol/read-program.ts";
import { securityHeaders } from "./protocol/security-headers.ts";
import {
  InvalidParams,
  ProtocolVersionUnsupported,
  ResumeRejected,
  ContractChanged,
  TransportUnavailable,
  WireEncodeFailed,
  withHeaders,
} from "./errors.ts";

export {
  InvalidParams,
  ProtocolVersionUnsupported,
  ResumeRejected,
  ContractChanged,
  TransportUnavailable,
  WireEncodeFailed,
  type ServeError,
} from "./errors.ts";

export { serve, teardown, type ServeOptions } from "./host.ts";

export { routes, type RoutesOptions, type Access } from "./protocol/routes.ts";

export { read, type ReadOptions } from "./protocol/read-program.ts";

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

/** The options of `mount`, `stream` and `state`: a read plus the contract value. */
export interface ContractReadOptions extends ReadOptions {
  readonly contract?: Contract.CanonicalValue;
}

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
        : Effect.succeed(
            HttpServerResponse.empty({
              status: 405,
              headers: { ...securityHeaders, allow: "GET, HEAD" },
            }),
          ),
    ),
  );
}

/**
 * Mount one declared stream; state addresses select the Durable State contract. A singleton
 * stream mounts at a path without params.
 */
export function mount<P, A, K, RD, RE, const Path extends `/${string}`>(
  declaration: {
    readonly paramSchema: StreamRoute.PathSchema<P>;
  } & Bindable<P, Streamsy.Address<A, K, RD, RE>>,
  path: Path & ExactPath<Path, NoInfer<P>>,
  options?: ContractReadOptions,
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

      return yield* readAddress(
        address,
        options ?? {},
        "collections" in address ? "state" : "stream",
        "collections" in address ? collectionDescriptor(address.collections) : Effect.succeed(null),
      );
    }),
  );
}

/** Durable Streams response for one resolved address. */
export function stream<A, K, RD, RE>(
  address: Streamsy.Address<A, K, RD, RE>,
  options: ContractReadOptions = {},
) {
  return readAddress(address, options, "stream", Effect.succeed(null));
}

/** Durable State response with replay-from-start recovery. Stored controls pass through. */
export function state<C extends DurableState.Collections, K, RD, RE>(
  address: StreamAddress.StateAddress<C, RD, RE> &
    Streamsy.Address<DurableState.CollectionsEvent<C>, K, RD, RE>,
  options: ContractReadOptions = {},
) {
  return readAddress(address, options, "state", collectionDescriptor(address.collections));
}

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Collection keys are decoded at this metadata boundary.
function collectionDescriptor(value: unknown) {
  return Effect.gen(function* () {
    const { route: matchedRoute } = yield* HttpRouter.RouteContext;

    const collections = yield* Schema.decodeUnknownEffect(
      Schema.Record(
        Schema.String,
        Schema.Struct({ key: Schema.Union([Schema.String, Schema.Finite]) }),
      ),
    )(value).pipe(
      Effect.mapError(
        () =>
          new WireEncodeFailed({ route: matchedRoute.path, detail: "Invalid collection metadata" }),
      ),
    );

    return Record.fromEntries(
      Array.map(Record.toEntries(collections), ([type, collection]) => [type, collection.key]),
    );
  });
}

const readAddress = Effect.fn("Http.readAddress")(function* <A, K, RD, RE>(
  address: Streamsy.Address<A, K, RD, RE>,
  options: ContractReadOptions,
  kind: "stream" | "state",
  descriptor: Effect.Effect<Contract.CanonicalValue, WireEncodeFailed, HttpRouter.RouteContext>,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const { route: matchedRoute } = yield* HttpRouter.RouteContext;
  const path = matchedRoute.path;

  const versionHeader =
    kind === "state" ? Contract.STATE_VERSION_HEADER : Contract.STREAM_VERSION_HEADER;

  const contractHeader =
    kind === "state" ? Contract.STATE_CONTRACT_HEADER : Contract.STREAM_CONTRACT_HEADER;

  const source =
    "template" in address.stream && Schema.is(Schema.String)(address.stream.template)
      ? address.stream.template
      : "";

  const collections = yield* descriptor;

  const fingerprint = Contract.contractFingerprint({
    kind,
    route: path,
    source,
    id: address.id,
    collections,
    params: Array.sort(
      Array.map(
        Array.filter(path.split("/"), (segment) => segment.startsWith(":")),
        (segment) => segment.slice(1),
      ),
      Order.String,
    ),
    version: 1,
    recovery: "replay-from-start",
    contract: options.contract ?? null,
  });

  const headers = { [versionHeader]: "1", [contractHeader]: fingerprint };

  const reject = (reason: Contract.ResumeRejectedReason) =>
    Effect.fail(
      withHeaders(
        new ResumeRejected({ route: path, reason, recovery: "replay-from-start" }),
        headers,
      ),
    );

  const received = request.headers[versionHeader] ?? "1";

  if (received !== "1")
    return yield* withHeaders(
      new ProtocolVersionUnsupported({
        route: path,
        supported: 1,
        received,
        recovery: "replay-from-start",
      }),
      headers,
    );

  if (
    request.headers[contractHeader] !== undefined &&
    request.headers[contractHeader] !== fingerprint
  )
    return yield* reject("contract-changed");

  if (kind === "state" && request.headers["x-streamsy-state-reset"] === "snapshot")
    return HttpServerResponse.text("Snapshot reset is unsupported; replay from -1", {
      status: 400,
      headers: { ...headers, ...securityHeaders },
    });
  const offset = new URL(request.url, "http://streamsy.internal").searchParams.get("offset");

  const resume =
    offset !== null && offset !== "-1" && offset !== "now" && request.method !== "HEAD";

  if (resume && !Schema.is(StreamsyOffset)(offset)) return yield* reject("invalid-offset");
  const service = yield* address.stream;

  return yield* readStream(address.id, options).pipe(
    Effect.provideService(StreamsReader, service.wire),
    Effect.map(HttpServerResponse.setHeaders(headers)),
    Effect.catchTags({
      StreamNotFound: () =>
        resume
          ? reject("history-unavailable")
          : Effect.succeed(
              HttpServerResponse.empty({
                status: 404,
                headers: { ...headers, ...securityHeaders },
              }),
            ),
      StreamGone: () =>
        resume
          ? reject("history-unavailable")
          : Effect.succeed(
              HttpServerResponse.empty({
                status: 410,
                headers: { ...headers, ...securityHeaders },
              }),
            ),
      InvalidReadRequest: () => reject("invalid-offset"),
      NotSupported: () =>
        Effect.succeed(
          HttpServerResponse.empty({
            status: 400,
            headers: { ...headers, ...securityHeaders },
          }),
        ),
      StorageFault: () =>
        Effect.fail(
          withHeaders(
            new TransportUnavailable({ route: path, detail: "Storage unavailable" }),
            headers,
          ),
        ),
      TransportFault: () =>
        Effect.fail(
          withHeaders(
            new TransportUnavailable({ route: path, detail: "Transport unavailable" }),
            headers,
          ),
        ),
    }),
  );
});

export interface ValueOptions {
  readonly cache?: {
    readonly visibility: "private" | "public";
    readonly maxAgeSeconds: number;
    readonly mustRevalidate: boolean;
  };
  readonly contract?: Contract.CanonicalValue;
}

/** Canonical JSON response for any computation, including mapped projection state. */
export const value = Effect.fn("Http.value")(function* <
  A,
  I extends Contract.CanonicalValue,
  E,
  R,
  RE,
>(
  schema: Schema.Codec<A, I, never, RE>,
  compute: Effect.Effect<A, E, R>,
  options: ValueOptions = {},
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const { route: matchedRoute } = yield* HttpRouter.RouteContext;
  const path = matchedRoute.path;
  const cache = options.cache ?? { visibility: "private", maxAgeSeconds: 0, mustRevalidate: true };
  const cacheControl = `${cache.visibility}, max-age=${cache.maxAgeSeconds}${cache.mustRevalidate ? ", must-revalidate" : ""}`;

  const fingerprint = Contract.contractFingerprint({
    kind: "value",
    route: path,
    cache: cacheControl,
    contract: options.contract ?? null,
  });

  const headers = { ...securityHeaders, [Contract.VALUE_CONTRACT_HEADER]: fingerprint };

  if (
    request.headers[Contract.VALUE_CONTRACT_HEADER] !== undefined &&
    request.headers[Contract.VALUE_CONTRACT_HEADER] !== fingerprint
  )
    return yield* withHeaders(new ContractChanged({ route: path, recovery: "refetch" }), headers);
  const computed = yield* compute;

  const encoded = yield* Schema.encodeEffect(schema)(computed).pipe(
    Effect.mapError(() =>
      withHeaders(
        new WireEncodeFailed({ route: path, detail: "Value cannot be encoded" }),
        headers,
      ),
    ),
  );

  const canonical = yield* Effect.try({
    try: () => Contract.canonicalJson(encoded),
    catch: () =>
      withHeaders(
        new WireEncodeFailed({ route: path, detail: "Value is not finite JSON" }),
        headers,
      ),
  });

  const etag = Contract.valueEtag(canonical);
  const responseHeaders = { ...headers, "cache-control": cacheControl, etag };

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
