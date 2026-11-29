import { Array, Effect, Pull, Schema, Stream } from "effect";
import { Sse } from "effect/encoding";
import { TransportFault } from "../fault.ts";
import { isValid } from "../offset/index.ts";
import * as Wire from "./wire.ts";

const operation = "readNext";

const control = Schema.fromJsonString(
  Schema.Struct({
    streamNextOffset: Schema.String.check(Schema.makeFilter(isValid)),
    streamCursor: Schema.optionalKey(Schema.String),
    streamClosed: Schema.optionalKey(Schema.Boolean),
    upToDate: Schema.optionalKey(Schema.Boolean),
  }),
);

const encoder = new TextEncoder();

const isTransportFault = Schema.is(TransportFault);

export const sseContentType = (contentType: string) =>
  contentType.split(";")[0]?.trim().toLowerCase() === "text/event-stream";

export const batches = (response: Wire.HttpResponse, contentType: string) =>
  Effect.gen(function* () {
    const encoding = Wire.header(response, "stream-sse-data-encoding");

    if (encoding !== undefined && encoding.toLowerCase() !== "base64")
      return yield* Wire.failure(
        operation,
        "response",
        `Unsupported SSE data encoding: ${encoding}`,
      );

    const bytes = (data: string) =>
      encoding === undefined
        ? Effect.succeed(encoder.encode(data))
        : Schema.decodeEffect(Schema.Uint8ArrayFromBase64)(data).pipe(
            Effect.mapError((cause) =>
              Wire.failure(operation, "decode", "Invalid base64 in SSE data", cause),
            ),
          );

    const pull = yield* response.stream.pipe(
      Stream.mapError((cause) =>
        Wire.failure(operation, "request", "Cannot read SSE response body", cause),
      ),
      Stream.decodeText(),
      // As in readNext, the server can put the whole available tail in one batch.
      Stream.pipeThroughChannel(Sse.decode({ maxEventSize: Infinity })),
      Stream.mapError((cause) =>
        isTransportFault(cause)
          ? cause
          : Wire.failure(operation, "decode", "Invalid SSE response body", cause),
      ),
      Stream.mapAccum(
        (): string[] => [],
        (data, event) => {
          if (event.event === "control") return [[], [{ data, control: event.data }]];

          if (event.event === "data") data.push(event.data);

          return [data, []];
        },
      ),
      // Return each complete batch before inspecting another control in the same chunk.
      Stream.rechunk(1),
      Stream.mapEffect((frame) =>
        Effect.gen(function* () {
          const position = yield* Schema.decodeEffect(control)(frame.control).pipe(
            Effect.mapError((cause) =>
              Wire.failure(operation, "decode", "Invalid SSE control", cause),
            ),
          );

          const messages = yield* Effect.forEach(frame.data, (data) =>
            bytes(data).pipe(
              Effect.flatMap((body) => Wire.decodeMessages(operation, contentType, body)),
            ),
          ).pipe(Effect.map(Array.flatten));

          const closed = position.streamClosed === true;

          return {
            contentType,
            messages,
            timedOut: frame.data.length === 0,
            nextOffset: position.streamNextOffset,
            cursor: position.streamCursor ?? "",
            // A closed SSE control omits upToDate, and closure is only reported at the tail.
            upToDate: closed || position.upToDate === true,
            closed,
          };
        }),
      ),
      Stream.toPull,
    );

    return {
      pull: pull.pipe(
        Pull.catchDone(() =>
          Effect.fail(
            Wire.failure(operation, "request", "SSE response ended before the next control"),
          ),
        ),
        Effect.map(([batch]) => batch),
      ),
    };
  });
