import { Effect, type Layer, Schema } from "effect";
import type { HttpClient, HttpRouter } from "effect/http";
import { Streamsy } from "@streamsy/core";
import type { StreamsReader, StreamsWriter } from "@streamsy/core/protocol";
import { Http, RemoteStreams } from "../src/index.ts";

class A extends Streamsy.json<A>()("GroupTypes/A", "a", {
  schema: Schema.String,
}) {}

class B extends Streamsy.bytes<B>()("GroupTypes/B", "b", {}) {}

const group = Streamsy.group(A, B);

type Equal<A, B> =
  // oxlint-disable-next-line typescript/no-unnecessary-type-parameters -- Universal quantification checks equality in both directions, including unions.
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

const remoteStreams = RemoteStreams.layer(group, { baseUrl: "http://localhost" });

const list = RemoteStreams.layer(Streamsy.group(A, B), { baseUrl: "http://localhost" });

const remote: Equal<Layer.Success<typeof remoteStreams>, A | B> = true;

const remoteList: Equal<Layer.Success<typeof list>, A | B> = true;

const client: Equal<Layer.Services<typeof remoteStreams>, HttpClient.HttpClient> = true;

void [remote, remoteList, client];

const routes = Http.routes(group, { access: "full" });

const routeRequirements: Equal<
  Layer.Services<typeof routes>,
  HttpRouter.HttpRouter | HttpRouter.Request.From<"Requires", A | B>
> = true;

// @ts-expect-error A group's host must explicitly choose an HTTP access policy.
Http.routes(group);

void routeRequirements;

const protocolRemote: Equal<
  Layer.Success<ReturnType<typeof RemoteStreams.layerProtocol>>,
  StreamsReader | StreamsWriter
> = true;

const mappedRemote = Effect.map(
  Effect.succeed({ baseUrl: "http://localhost" }),
  RemoteStreams.layerProtocol,
);

const pointFreeRemote: Equal<
  Layer.Success<Effect.Success<typeof mappedRemote>>,
  StreamsReader | StreamsWriter
> = true;

void [protocolRemote, pointFreeRemote];

// @ts-expect-error Application RemoteStreams always requires streams.
RemoteStreams.layer({ baseUrl: "http://localhost" });

// @ts-expect-error Application HTTP always requires streams.
Http.routes({ prefix: "/streams" });

// @ts-expect-error HTTP requires an explicit group.
Http.routes([A], { access: "read" });
