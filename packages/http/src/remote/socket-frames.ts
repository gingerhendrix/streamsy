/**
 * The client side of `streamsy-live.v1`: frames in, `ReadNextResult` batches out.
 *
 * The server sends `open`, then a binary `data` frame and a `control` text frame
 * for each batch. A batch is built as the SSE decoder builds one: the `data`
 * payloads hold exact catch-up bodies, and the `control` moves the offset.
 */
import { Array, Effect, Option, Predicate, Schema } from "effect";
import { Socket } from "effect/socket";
import {
  type ReadNextError,
  type ReadNextResult,
  type StreamId,
  Offset,
  StreamGone,
  StreamNotFound,
  TransportFault,
} from "@streamsy/core";
import { LIVE_PONG, LIVE_SOCKET_PROTOCOL, LiveCloseCode } from "../protocol/live-frames.ts";
import * as Wire from "./wire.ts";

const operation = "readNext";

/** The socket fell behind the server's byte cap. The reader continues over HTTP. */
export class CatchUpRequired extends Schema.TaggedError<
  CatchUpRequired,
  { readonly brand: unique symbol }
>()("CatchUpRequired", {}) {}

/** How a connection ends. Internal: a reader never returns it to a caller. */
export type End = ReadNextError | TransportFault | CatchUpRequired;

const OpenFrame = Schema.Struct({
  type: Schema.Literal("open"),
  protocol: Schema.String,
  contentType: Schema.String,
  streamNextOffset: Schema.String,
});

const ControlFrame = Schema.Struct({
  type: Schema.Literal("control"),
  streamNextOffset: Schema.String,
  streamCursor: Schema.optionalKey(Schema.String),
  streamClosed: Schema.optionalKey(Schema.Boolean),
  upToDate: Schema.optionalKey(Schema.Boolean),
});

const TextFrame = Schema.fromJsonString(Schema.Union([OpenFrame, ControlFrame]));

const decodeText = Schema.decodeEffect(TextFrame);

const isOpen = Schema.is(OpenFrame);

const isClose = Schema.is(Socket.SocketCloseError);

const protocolFault = (message: string, cause?: unknown) =>
  Wire.failure(operation, "decode", message, cause);

/** Decodes the frames of one socket in order. */
export interface FrameDecoder {
  /** The content type from `open`, once it has arrived. */
  readonly contentType: () => string | undefined;
  /** A batch when the frame is a `control` that completes one. */
  readonly push: (
    frame: string | Uint8Array,
  ) => Effect.Effect<Option.Option<ReadNextResult>, TransportFault>;
}

export const frameDecoder = (): FrameDecoder => {
  let contentType: string | undefined;
  let pending: Array<Uint8Array> = [];

  const control = (frame: typeof ControlFrame.Type, mediaType: string) =>
    Effect.gen(function* () {
      const data = pending;
      pending = [];

      // A control at `-1` or `now` marks a first page over the catch-up cap. Close 4100 follows.
      if (!Offset.is(frame.streamNextOffset)) return Option.none<ReadNextResult>();

      const messages = yield* Effect.forEach(data, (bytes) =>
        Wire.decodeMessages(operation, mediaType, bytes),
      ).pipe(Effect.map(Array.flatten));

      const closed = frame.streamClosed === true;

      return Option.some<ReadNextResult>({
        contentType: mediaType,
        messages,
        timedOut: data.length === 0,
        nextOffset: frame.streamNextOffset,
        cursor: frame.streamCursor ?? "",
        // A closed control omits upToDate, and closure is only reported at the tail.
        upToDate: closed || frame.upToDate === true,
        closed,
      });
    });

  const push: FrameDecoder["push"] = (frame) =>
    Effect.gen(function* () {
      if (!Predicate.isString(frame)) {
        if (contentType === undefined) return yield* protocolFault("Data frame before open");
        pending.push(frame);

        return Option.none();
      }

      if (frame === LIVE_PONG) return Option.none();

      const decoded = yield* decodeText(frame).pipe(
        Effect.mapError((cause) => protocolFault("Invalid live socket frame", cause)),
      );

      if (isOpen(decoded)) {
        if (contentType !== undefined) return yield* protocolFault("Second open frame");

        if (decoded.protocol !== LIVE_SOCKET_PROTOCOL)
          return yield* protocolFault(`Unsupported live socket protocol: ${decoded.protocol}`);
        contentType = decoded.contentType;

        return Option.none();
      }

      if (contentType === undefined) return yield* protocolFault("Control frame before open");

      return yield* control(decoded, contentType);
    });

  return { contentType: () => contentType, push };
};

/** What a socket failure means for the reader. */
export const socketEnd = (id: StreamId, error: Socket.SocketError): End => {
  const reason = error.reason;

  if (!isClose(reason))
    return Wire.failure(operation, "request", `Live socket failed: ${error.message}`, error);

  switch (reason.code) {
    case LiveCloseCode.CatchUpRequired:
      return new CatchUpRequired();
    case LiveCloseCode.NotFound:
      return new StreamNotFound({ id });
    case LiveCloseCode.Gone:
      return new StreamGone({ id });
    case LiveCloseCode.BadMessage:
      // The server rejected a client message: a client defect, so not retryable.
      return Wire.failure(
        operation,
        "response",
        `Live socket closed with code ${reason.code}: the server rejected a client message`,
        error,
      );
    default:
      return Wire.failure(
        operation,
        "request",
        `Live socket closed with code ${reason.code}`,
        error,
      );
  }
};

/** A socket that sent no frame, not even `pong`, within the deadline. */
export const deadSocket = (): TransportFault =>
  new TransportFault({
    operation,
    reason: "request",
    message: "Live socket sent no frame before the deadline",
  });
