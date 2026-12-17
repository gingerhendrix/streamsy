import { Array, Effect, type Layer, Option } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { StreamId, type Streamsy } from "@streamsy/core";
import { checkStreams, type Identifiers } from "@streamsy/core/internal";
import { app, type HttpOptions } from "./program.ts";
import { requestUrl } from "./route.ts";
import { streamPath } from "./stream-path-service.ts";
import { discardRequestBody } from "./request-body-discard.ts";
import { securityHeaders } from "./security-headers.ts";
import { fromWeb } from "./responses.ts";
import { readSnapshot, type SnapshotServices, type SnapshotSource } from "./snapshot.ts";

type RouteLayer<R> = Layer.Layer<
  never,
  never,
  HttpRouter.HttpRouter | HttpRouter.Request.From<"Requires", Exclude<R, HttpRouter.Provided>>
>;

export interface Access<S extends Streamsy.Any = Streamsy.Any> {
  readonly stream: S;
  /** append permits POST; full also permits PUT and DELETE. */
  readonly access: "read" | "append" | "full";
}

/** The `allow` header for each access level. */
const allowedMethods: Readonly<Record<Access["access"], string>> = {
  read: "GET, HEAD, OPTIONS",
  append: "GET, HEAD, POST, OPTIONS",
  full: "GET, HEAD, PUT, POST, DELETE, OPTIONS",
};

/** `Sources` is the tuple of snapshot sources, whose services the mount requires. */
export interface RoutesOptions<
  Sources extends ReadonlyArray<SnapshotSource<any>> = readonly [],
> extends Omit<HttpOptions, "pathPrefix"> {
  readonly prefix?: `/${string}`;
  /** The access of each stream on this mount. */
  readonly access: Access["access"] | ((stream: Streamsy.Any) => Access["access"]);
  /** Sources for `snapshot=materialized` reads. The mount requires their services. */
  readonly snapshots?: Sources;
}

/** One prefix controls both route registration and protocol path stripping. */
export function routes<
  const Keys extends ReadonlyArray<Streamsy.Any>,
  const Sources extends ReadonlyArray<SnapshotSource<any>> = readonly [],
>(
  group: Streamsy.Group<Keys>,
  options: RoutesOptions<Sources>,
): RouteLayer<Identifiers<Keys> | SnapshotServices<Sources>>;
export function routes(
  group: Streamsy.Group,
  options: RoutesOptions<ReadonlyArray<SnapshotSource>>,
) {
  const entries: ReadonlyArray<Access> = Array.map(group.streams, (stream) => ({
    stream,
    // oxlint-disable-next-line anti-slop/no-runtime-typeof -- The typed mount policy is a literal or callback.
    access: typeof options.access === "function" ? options.access(stream) : options.access,
  }));

  const settings = options;
  const prefix = settings.prefix?.replace(/\/$/, "") || "/";

  if (!prefix.startsWith("/") || /[?:#*]/.test(prefix) || prefix.includes("//")) {
    throw new RangeError("HTTP prefix must be an absolute literal path");
  }

  const path = streamPath(prefix);
  const program = app({ ...settings, pathPrefix: prefix });
  checkStreams(Array.map(entries, (entry) => entry.stream));

  const handler = Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    const id = url === undefined ? undefined : path.strip(url.pathname);

    const entry = Option.getOrUndefined(
      Array.findFirst(entries, ({ stream }) => id !== undefined && stream.match(id)),
    );

    if (entry === undefined) {
      yield* discardRequestBody(request);

      return HttpServerResponse.empty({ status: 404, headers: securityHeaders });
    }

    const allow = allowedMethods[entry.access];

    if (entry.access !== "full" && !allow.split(", ").includes(request.method)) {
      yield* discardRequestBody(request);

      return HttpServerResponse.empty({
        status: 405,
        headers: { ...securityHeaders, allow },
      });
    }

    const service = yield* entry.stream;

    if (request.method === "GET" && url !== undefined && id !== undefined) {
      const snapshot = yield* readSnapshot(
        options.snapshots ?? [],
        service.wire,
        StreamId.make(id),
        url,
        new Headers(request.headers),
        options.cacheVisibility ?? "private",
      );

      if (Option.isSome(snapshot))
        return HttpServerResponse.setHeaders(fromWeb(snapshot.value), securityHeaders);
    }

    const response = yield* program.pipe(
      Effect.provideService(StreamsReader, service.wire),
      Effect.provideService(StreamsWriter, service.wire),
    );

    return request.method === "OPTIONS" && entry.access !== "full"
      ? HttpServerResponse.setHeader(response, "access-control-allow-methods", allow)
      : response;
  });

  return HttpRouter.add("*", prefix === "/" ? "/*" : `/${prefix.slice(1)}/*`, handler);
}
