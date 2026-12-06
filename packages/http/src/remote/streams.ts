import type { Streamsy } from "@streamsy/core";
import { bind, type Identifiers } from "@streamsy/core/internal";
import { Context, Effect, Fiber, Layer, Scope } from "effect";
import { HttpClient, type HttpClientRequest } from "effect/http";
import { Socket } from "effect/socket";
import { StreamId } from "@streamsy/core";
import { NotSupported } from "@streamsy/core";
import { validateCreateOptions } from "@streamsy/core/internal";
import { TransportFault } from "@streamsy/core";
import { StreamsReader, StreamsWriter, type Reader, type Writer } from "@streamsy/core/protocol";
import { capabilities, requests, type Options } from "./request.ts";
import * as Response from "./response.ts";
import { batches, sseContentType } from "./sse-response.ts";
import { socketReadNext } from "./socket.ts";
import { sseReadNext } from "./sse.ts";
import { contentType, failure, header, type HttpResponse } from "./wire.ts";

export type { Capabilities, Options } from "./request.ts";

export { TransportFault } from "@streamsy/core";

type Decoder<A, E> = (operation: Response.Operation, response: HttpResponse) => Effect.Effect<A, E>;

/** `HttpClient` always. `WebSocketConstructor` when `live` can be `"websocket"`. */
export type Requirements<O extends Options> =
  | HttpClient.HttpClient
  | ([Extract<O["live" & keyof O], "websocket">] extends [never]
      ? never
      : Socket.WebSocketConstructor);

/** Generic reader and writer over HTTP for the protocol tier. */
export function layerProtocol<const O extends Options>(
  options: O,
): Layer.Layer<StreamsReader | StreamsWriter, TransportFault, Requirements<O>>;
export function layerProtocol(options: Options) {
  return Layer.effectContext(
    Effect.gen(function* () {
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const owner = yield* Scope.Scope;
      const enabled = capabilities(options);

      const request = yield* Effect.try({
        try: () => requests(options),
        catch: (cause) =>
          new TransportFault({
            operation: "layer",
            reason: "configuration",
            message: "Invalid remote configuration",
            cause,
          }),
      });

      const owned = <A, E>(body: Effect.Effect<A, E>) =>
        body.pipe(
          Effect.forkIn(owner),
          Effect.flatMap((fiber) =>
            Fiber.join(fiber).pipe(Effect.ensuring(Fiber.interrupt(fiber))),
          ),
        );

      const send = (
        operation: Response.Operation,
        make: () => HttpClientRequest.HttpClientRequest,
      ) =>
        Effect.gen(function* () {
          const input = yield* Effect.try({
            try: make,
            catch: (cause) =>
              new TransportFault({
                operation,
                reason: "configuration",
                message: "Invalid request",
                cause,
              }),
          });

          return yield* client.execute(input).pipe(
            Effect.mapError(
              (cause) =>
                new TransportFault({
                  operation,
                  reason: "request",
                  message: "HTTP request failed",
                  cause,
                }),
            ),
          );
        });

      const execute = <A, E>(
        operation: Response.Operation,
        make: () => HttpClientRequest.HttpClientRequest,
        decode: Decoder<A, E>,
      ) =>
        owned(
          Effect.scoped(
            send(operation, make).pipe(Effect.flatMap((response) => decode(operation, response))),
          ),
        );

      const head: Reader<TransportFault>["head"] = (id) =>
        execute(
          "head",
          () => request.head(id),
          (operation, response) => Response.head(operation, response, { id }),
        );

      const decodeNext = (response: HttpResponse, id: StreamId) =>
        Effect.gen(function* () {
          const originalType =
            response.status === 204 && header(response, "content-type") === undefined
              ? (yield* head(id)).contentType
              : undefined;

          return yield* Response.readNext("readNext", response, { id, contentType: originalType });
        });

      const sse =
        options.live === "sse"
          ? sseReadNext(owner, (id, input) =>
              Effect.gen(function* () {
                const response = yield* send("readNext", () => request.readNext(id, input));

                if (response.status !== 200) return yield* decodeNext(response, id);
                const mediaType = yield* contentType("readNext", response);

                if (!sseContentType(mediaType))
                  return yield* failure(
                    "readNext",
                    "response",
                    `Expected an SSE response, received ${mediaType}`,
                  );

                // The SSE response's Content-Type describes its framing.
                const meta = yield* head(id);

                return yield* batches(response, meta.contentType);
              }),
            )
          : undefined;

      const read: Reader<TransportFault>["read"] = (id, input) =>
        execute(
          "read",
          () => request.read(id, input),
          (operation, response) => Response.read(operation, response, { id }),
        );

      const longPoll: Reader<TransportFault>["readNext"] = (id, input) =>
        execute(
          "readNext",
          () => request.readNext(id, input),
          (_, response) => decodeNext(response, id),
        );

      // The constructor is read only in websocket mode, so other modes do not require it.
      const socket =
        options.live === "websocket"
          ? socketReadNext(owner, {
              construct: yield* Socket.WebSocketConstructor,
              headers: options.headers,
              socketUrl: request.socketUrl,
              longPoll,
              read,
            })
          : undefined;

      const reader: Reader<TransportFault> = {
        head,
        read,
        readNext: (id, input) =>
          sse !== undefined
            ? owned(sse(id, input))
            : socket !== undefined
              ? owned(socket(id, input))
              : longPoll(id, input),
      };

      const writer: Writer<TransportFault> = {
        create: (id, input) =>
          validateCreateOptions(id, input).pipe(
            Effect.andThen(
              execute(
                "create",
                () => request.create(id, input),
                (operation, response) =>
                  Response.create(operation, response, {
                    id,
                    source:
                      input?.forkedFrom === undefined ? undefined : StreamId.make(input.forkedFrom),
                  }),
              ),
            ),
          ),
        fork: (id, source, input) =>
          validateCreateOptions(id, input).pipe(
            Effect.andThen(
              execute(
                "create",
                () => request.create(id, { ...input, forkedFrom: source }),
                (operation, response) => Response.create(operation, response, { id, source }),
              ),
            ),
          ),
        append: (id, input) => {
          if (input.expectedOffset !== undefined && !enabled.expectedOffset)
            return Effect.fail(
              new NotSupported({
                id,
                feature: "expected-offset",
                hint: "capabilities.expectedOffset is false on RemoteStreams. Remove it or set it to true when the server enforces it",
              }),
            );

          if (input.producer !== undefined && !enabled.producer)
            return Effect.fail(
              new NotSupported({
                id,
                feature: "producer",
                hint: "capabilities.producer is false on RemoteStreams. Remove it or set it to true when the server enforces it",
              }),
            );

          return execute(
            "append",
            () => request.append(id, input),
            (operation, response) =>
              Response.append(operation, response, {
                id,
                expectedOffset: input.expectedOffset,
                producer: input.producer !== undefined,
              }),
          );
        },
        remove: (id) =>
          execute(
            "remove",
            () => request.remove(id),
            (operation, response) => Response.remove(operation, response, { id }),
          ),
      };

      return Context.make(StreamsReader, reader).pipe(Context.add(StreamsWriter, writer));
    }),
  );
}

/** Remote streams have no local change feed. */
export function layer<const Keys extends ReadonlyArray<Streamsy.Any>, const O extends Options>(
  group: Streamsy.Group<Keys>,
  options: O,
): Layer.Layer<Identifiers<Keys>, TransportFault, Requirements<O>>;
export function layer(group: Streamsy.Group, options: Options) {
  const protocol = layerProtocol(options);

  return bind(protocol, group);
}
