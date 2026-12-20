import { Clock, Effect, Option, Random } from "effect";
import { HttpServerResponse } from "effect/http";
import type { Reader } from "@streamsy/core/protocol";
import type { StreamsFault } from "@streamsy/core";
import type { StreamId } from "@streamsy/core";
import { horizonOf, isStreamsyOffset, keepHorizon } from "@streamsy/core/internal";
import type { StartOffset } from "@streamsy/core";
import * as Etags from "./etag-builder.ts";
import * as MessageBody from "./message-body-codec.ts";
import { readQueryParser } from "./read-query-parser.ts";
import * as Responses from "./responses.ts";
import { sse } from "./sse.ts";
import type { ReadNextError } from "@streamsy/core";
import type { ReadNextResult } from "@streamsy/core";
import { generateCursor } from "@streamsy/core/internal";
import { ShutdownSignal, type ShutdownSignalService } from "./shutdown-signal.ts";
import { upgradeRequired } from "./live-frames.ts";

const responses = Responses;

const bodyCodec = MessageBody;

const etags = Etags;

const queryParser = readQueryParser(isStreamsyOffset);

/**
 * The reply a parked long poll gives when the host drains. At an offset it has no messages and
 * the same offset, and the HTTP layer turns it into the same `204` as a long-poll timeout, so a
 * client reconnects as it always does. The next read, on this host or the next one, returns
 * anything that arrived. A read from the start has no offset to return to: the first offset of a
 * trimmed stream would give `410`. So it reads once more, and gives what it finds.
 */
const drainReply = Effect.fn("Http.drainReply")(function* (
  reader: Reader<StreamsFault>,
  id: StreamId,
  offset: StartOffset,
  cursor: string | undefined,
) {
  const now = yield* Clock.currentTimeMillis;
  const random = yield* Random.next;
  const next = generateCursor({ now: () => now }, cursor, () => random);

  if (offset === "-1") {
    const page = yield* reader.read(id, { offset, touch: false });

    return keepHorizon(
      { ...page, timedOut: page.messages.length === 0, cursor: next } satisfies ReadNextResult,
      page,
    );
  }

  const head = yield* reader.head(id);

  return {
    contentType: head.contentType,
    messages: [],
    nextOffset: offset === "now" ? head.offset : offset,
    upToDate: true,
    closed: false,
    timedOut: true,
    cursor: next,
  } satisfies ReadNextResult;
});

/**
 * The `Stream-Touch` request header, a Streamsy extension. `false` asks the read
 * not to renew a sliding TTL. Any other value, or no header, keeps the renewal.
 */
export const touchHeader = (headers: Headers): boolean | undefined =>
  headers.get("stream-touch")?.trim().toLowerCase() === "false" ? false : undefined;

/** Park on `readNext` until data, timeout, or the host's drain signal. */
const longPoll = (
  reader: Reader<StreamsFault>,
  id: StreamId,
  offset: StartOffset,
  cursor: string | undefined,
  touch: boolean | undefined,
  signal: Option.Option<ShutdownSignalService>,
) => {
  const wait = reader.readNext(id, { offset, cursor, touch });

  if (Option.isNone(signal)) return wait;

  const drained = signal.value.draining.pipe(
    Effect.andThen(drainReply(reader, id, offset, cursor)),
  );

  return signal.value.track(Effect.raceFirst(wait, drained));
};

export const read = Effect.fn("Http.read")(function* (
  reader: Reader<StreamsFault>,
  id: StreamId,
  url: URL,
  requestHeaders: Headers,
  visibility: "private" | "public",
  sseDeadlineMs?: number,
): Effect.fn.Return<
  Response | HttpServerResponse.HttpServerResponse,
  StreamsFault | ReadNextError
> {
  const query = queryParser.parse(url);

  if (!query.ok) return query.response;
  const offset = query.offset;
  const touch = touchHeader(requestHeaders);

  if (offset === "now" && !query.live) {
    const result = yield* reader.read(id, { offset: "now", touch });

    const headers = new Headers({
      "content-type": result.contentType,
      "stream-next-offset": result.nextOffset,
      "stream-up-to-date": "true",
      "cache-control": "no-store",
    });

    if (result.closed) headers.set("stream-closed", "true");

    return new Response(bodyCodec.emptyBodyForContentType(result.contentType), { headers });
  }

  if (query.live && !offset) return responses.badRequest("offset required for live modes");

  // A host that serves the socket transport takes the upgrade before this program runs.
  if (query.live === "websocket") return upgradeRequired();
  const signal = yield* Effect.serviceOption(ShutdownSignal);

  if (query.live === "sse" && offset) {
    // Before the `200`, so that a failure such as `OffsetGone` gives its own status.
    const first = yield* reader.read(id, { offset, touch });

    return sse(
      reader,
      id,
      first,
      query.cursor,
      sseDeadlineMs,
      Option.getOrUndefined(signal),
      touch,
    );
  }

  const live = query.live === "long-poll" && offset !== undefined;

  const result =
    live && offset !== undefined
      ? yield* longPoll(reader, id, offset, query.cursor, touch, signal)
      : yield* reader
          .read(id, { offset, touch })
          .pipe(Effect.map((batch) => keepHorizon({ ...batch, cursor: undefined }, batch)));

  const headers = new Headers({ "stream-next-offset": result.nextOffset });

  if (result.closed) headers.set("stream-closed", "true");

  if (result.upToDate) headers.set("stream-up-to-date", "true");

  if (live && !result.closed && result.cursor !== undefined)
    headers.set("stream-cursor", result.cursor);

  if (live && result.messages.length === 0) {
    headers.set("cache-control", "no-store");

    return responses.empty(204, headers);
  }

  const fromStart = offset === undefined || offset === "-1";

  const etag = etags.forCatchUp(
    url.pathname,
    offset ?? "-1",
    result.nextOffset,
    result.closed,
    fromStart ? horizonOf(result) : undefined,
  );

  const cacheControl = fromStart
    ? responses.startCacheControl(visibility)
    : responses.cacheControlForVisibility(visibility);

  const literalNow = live && query.offset === "now";
  headers.set("cache-control", literalNow ? "no-store" : cacheControl);

  if (!literalNow) {
    if (requestHeaders.get("if-none-match") === etag)
      return responses.empty(304, { etag, "cache-control": cacheControl });
    headers.set("etag", etag);
  }

  headers.set("content-type", result.contentType);

  return new Response(bodyCodec.encodeHttpBody(result.messages, result.contentType), { headers });
});
