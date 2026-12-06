/** `RemoteStreams` requires `Socket.WebSocketConstructor` only when `live` can be `"websocket"`. */
import { type Layer, Schema } from "effect";
import type { HttpClient } from "effect/http";
import type { Socket } from "effect/socket";
import { Streamsy } from "@streamsy/core";
import { RemoteStreams } from "../src/index.ts";

type Equal<A, B> =
  // oxlint-disable-next-line typescript/no-unnecessary-type-parameters -- Universal quantification checks equality in both directions, including unions.
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;

type Both = HttpClient.HttpClient | Socket.WebSocketConstructor;

class Notes extends Streamsy.json<Notes>()("WebSocketTypes/Notes", "notes", {
  schema: Schema.String,
}) {}

const baseUrl = "http://localhost/streams";

declare const mode: "long-poll" | "websocket";

declare const annotated: RemoteStreams.Options;

declare const legacy: {
  readonly baseUrl: string;
  readonly live?: "long-poll" | "sse";
};

const plain = RemoteStreams.layerProtocol({ baseUrl });

const sse = RemoteStreams.layerProtocol({ baseUrl, live: "sse" });

const websocket = RemoteStreams.layerProtocol({ baseUrl, live: "websocket" });

const either = RemoteStreams.layerProtocol({ baseUrl, live: mode });

const wide = RemoteStreams.layerProtocol(annotated);

const old = RemoteStreams.layerProtocol(legacy);

const grouped = RemoteStreams.layer(Streamsy.group(Notes), { baseUrl, live: "websocket" });

const groupedPlain = RemoteStreams.layer(Streamsy.group(Notes), { baseUrl });

const checks: [
  Equal<Layer.Services<typeof plain>, HttpClient.HttpClient>,
  Equal<Layer.Services<typeof sse>, HttpClient.HttpClient>,
  Equal<Layer.Services<typeof websocket>, Both>,
  Equal<Layer.Services<typeof either>, Both>,
  Equal<Layer.Services<typeof wide>, Both>,
  Equal<Layer.Services<typeof old>, HttpClient.HttpClient>,
  Equal<Layer.Services<typeof grouped>, Both>,
  Equal<Layer.Services<typeof groupedPlain>, HttpClient.HttpClient>,
  Equal<RemoteStreams.Requirements<{ readonly baseUrl: string }>, HttpClient.HttpClient>,
] = [true, true, true, true, true, true, true, true, true];

void checks;
