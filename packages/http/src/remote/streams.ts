import type { StartOffset, Streamsy } from "@streamsy/core";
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

/** How many streams a layer remembers the content type of. */
const knownTypesCapacity = 1024;

/**
 * The last content type seen for each stream. A long poll that times out
 * answers 204 without `Content-Type`, so the type lets it skip a `HEAD`.
 * The layer owns the map, and the oldest entry leaves when it is full.
 */
const knownTypes = () => {
  const types = new Map<StreamId, string>();

  return {
    get: (id: StreamId) => types.get(id),
    remember: (id: StreamId, type: string) => {
      types.delete(id);
      types.set(id, type);

      if (types.size <= knownTypesCapacity) return;

      for (const oldest of types.keys()) {
        types.delete(oldest);

        return;
      }
    },
    forget: (id: StreamId) => {
      types.delete(id);
    },
  };
};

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
      const types = knownTypes();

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

      // An absent or removed stream may come back with another content type.
      const forgetMissing = (id: StreamId, response: HttpResponse) =>
        Effect.sync(() => {
          if (response.status === 404 || response.status === 410) types.forget(id);
        });

      const execute = <A, E>(
        operation: Response.Operation,
        id: StreamId,
        make: () => HttpClientRequest.HttpClientRequest,
        decode: Decoder<A, E>,
      ) =>
        owned(
          Effect.scoped(
            send(operation, make).pipe(
              Effect.tap((response) => forgetMissing(id, response)),
              Effect.flatMap((response) => decode(operation, response)),
            ),
          ),
        );

      const remember = (id: StreamId) => (result: { readonly contentType: string }) =>
        Effect.sync(() => types.remember(id, result.contentType));

      const head: Reader<TransportFault>["head"] = (id) =>
        execute(
          "head",
          id,
          () => request.head(id),
          (operation, response) => Response.head(operation, response, { id }),
        ).pipe(Effect.tap(remember(id)));

      /** The stream's content type, from a known value or else from a `HEAD`. */
      const originalType = (id: StreamId) =>
        Effect.suspend(() => {
          const known = types.get(id);

          return known === undefined
            ? head(id).pipe(Effect.map((meta) => meta.contentType))
            : Effect.succeed(known);
        });

      const decodeNext = (response: HttpResponse, id: StreamId, offset: StartOffset) =>
        Effect.gen(function* () {
          const known =
            response.status === 204 && header(response, "content-type") === undefined
              ? yield* originalType(id)
              : undefined;

          return yield* Response.readNext("readNext", response, {
            id,
            contentType: known,
            offset,
          });
        }).pipe(Effect.tap(remember(id)));

      const sse =
        options.live === "sse"
          ? sseReadNext(owner, (id, input) =>
              Effect.gen(function* () {
                const response = yield* send("readNext", () => request.readNext(id, input));
                yield* forgetMissing(id, response);

                if (response.status !== 200) return yield* decodeNext(response, id, input.offset);
                const mediaType = yield* contentType("readNext", response);

                if (!sseContentType(mediaType))
                  return yield* failure(
                    "readNext",
                    "response",
                    `Expected an SSE response, received ${mediaType}`,
                  );

                // The SSE response's Content-Type describes its framing.
                return yield* batches(response, yield* originalType(id));
              }),
            )
          : undefined;

      const read: Reader<TransportFault>["read"] = (id, input) =>
        execute(
          "read",
          id,
          () => request.read(id, input),
          (operation, response) =>
            Response.read(operation, response, { id, offset: input?.offset }),
        ).pipe(Effect.tap(remember(id)));

      const longPoll: Reader<TransportFault>["readNext"] = (id, input) =>
        execute(
          "readNext",
          id,
          () => request.readNext(id, input),
          (_, response) => decodeNext(response, id, input.offset),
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
                id,
                () => request.create(id, input),
                (operation, response) =>
                  Response.create(operation, response, {
                    id,
                    source:
                      input?.forkedFrom === undefined ? undefined : StreamId.make(input.forkedFrom),
                  }),
              ),
            ),
            Effect.tap(remember(id)),
          ),
        fork: (id, source, input) =>
          validateCreateOptions(id, input).pipe(
            Effect.andThen(
              execute(
                "create",
                id,
                () => request.create(id, { ...input, forkedFrom: source }),
                (operation, response) => Response.create(operation, response, { id, source }),
              ),
            ),
            Effect.tap(remember(id)),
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
            id,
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
            id,
            () => request.remove(id),
            (operation, response) => Response.remove(operation, response, { id }),
          ).pipe(Effect.tap(() => Effect.sync(() => types.forget(id)))),
        compact: (id) => ownerOnly(id, "compact"),
        trim: (id) => ownerOnly(id, "trim"),
        replace: (id) => ownerOnly(id, "compact"),
      };

      return Context.make(StreamsReader, reader).pipe(Context.add(StreamsWriter, writer));
    }),
  );
}

/** HTTP has no route that removes messages. */
const ownerOnly = (id: StreamId, feature: "compact" | "trim") =>
  Effect.fail(
    new NotSupported({
      id,
      feature,
      hint: `Call ${feature} in the process that owns the stream's storage`,
    }),
  );

/** Remote streams have no local change feed. */
export function layer<const Keys extends ReadonlyArray<Streamsy.Any>, const O extends Options>(
  group: Streamsy.Group<Keys>,
  options: O,
): Layer.Layer<Identifiers<Keys>, TransportFault, Requirements<O>>;
export function layer(group: Streamsy.Group, options: Options) {
  const protocol = layerProtocol(options);

  return bind(protocol, group);
}
