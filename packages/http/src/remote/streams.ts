import { bind, type Any, type Identifiers } from "../toolkit/streamsy.ts";
import type * as Group from "../toolkit/streamsy.ts";
import { Context, Effect, Fiber, Layer, Scope } from "effect";
import { HttpClient, type HttpClientRequest } from "effect/http";
import { StreamId } from "../schema/index.ts";
import { NotSupported } from "../protocol/errors.ts";
import { validateCreateOptions } from "../policy/create-validation.ts";
import { TransportFault } from "../fault.ts";
import { StreamsReader, StreamsWriter, type Reader, type Writer } from "../protocol/tags.ts";
import { requests, type Options } from "./request.ts";
import * as Response from "./response.ts";
import { batches, sseContentType } from "./sse-response.ts";
import { sseReadNext } from "./sse.ts";
import { contentType, failure, header, type HttpResponse } from "./wire.ts";

export type { Options } from "./request.ts";

export { TransportFault } from "../fault.ts";

type Decoder<A, E> = (operation: Response.Operation, response: HttpResponse) => Effect.Effect<A, E>;

/** Generic reader and writer over HTTP for the protocol tier. */
export const layerProtocol = (options: Options) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const client = HttpClient.withScope(yield* HttpClient.HttpClient);
      const owner = yield* Scope.Scope;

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

      const reader: Reader<TransportFault> = {
        head,
        read: (id, input) =>
          execute(
            "read",
            () => request.read(id, input),
            (operation, response) => Response.read(operation, response, { id }),
          ),
        readNext: (id, input) =>
          sse === undefined
            ? execute(
                "readNext",
                () => request.readNext(id, input),
                (_, response) => decodeNext(response, id),
              )
            : owned(sse(id, input)),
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
          if (input.expectedOffset !== undefined && options.capabilities?.expectedOffset !== true)
            return Effect.fail(new NotSupported({ id, feature: "expected-offset" }));

          if (input.producer !== undefined && options.capabilities?.producer !== true)
            return Effect.fail(new NotSupported({ id, feature: "producer" }));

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

/** Remote streams have no local change feed. */
export function layer<const Keys extends ReadonlyArray<Any>>(
  group: Group.Group<Keys>,
  options: Options,
): Layer.Layer<Identifiers<Keys>, TransportFault, HttpClient.HttpClient>;
export function layer(group: Group.Group, options: Options) {
  const protocol = layerProtocol(options);

  return bind(protocol, group);
}
