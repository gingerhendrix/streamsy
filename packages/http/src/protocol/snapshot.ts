import { Array, Clock, Effect, Option, Random } from "effect";
import { DurableState, type Offset, type StreamId, type StreamsFault } from "@streamsy/core";
import { generateCursor, isStreamsyOffset } from "@streamsy/core/internal";
import type { Reader } from "@streamsy/core/protocol";
import * as Etags from "./etag-builder.ts";
import { touchHeader } from "./read.ts";
import { readQueryParser } from "./read-query-parser.ts";
import * as Responses from "./responses.ts";

/** The current rows of one State stream. */
export interface StateSnapshot {
  /** The stream offset that the rows reflect. */
  readonly offset: Offset;
  readonly rows: ReadonlyArray<{
    readonly type: string;
    readonly key: string;
    /** The row in its JSON form, as the collection schema encodes it. */
    readonly value: unknown;
  }>;
}

/** Gives the current rows of State streams, for example `StateTable.snapshots(Table)`. */
export interface SnapshotSource<R = never> {
  /** `None` when this source does not serve the stream, or the stream has an open snapshot. */
  readonly snapshot: (id: StreamId) => Effect.Effect<Option.Option<StateSnapshot>, StreamsFault, R>;
}

/** The services that the sources of a mount require. */
export type SnapshotServices<Sources extends ReadonlyArray<SnapshotSource<any>>> = ServicesOf<
  Sources[number]
>;

// Distributes, so that no sources give `never` and several give the union.
type ServicesOf<Source> = Source extends SnapshotSource<infer R> ? R : never;

const queryParser = readQueryParser(isStreamsyOffset);

/** The live mode of a read that a snapshot can answer, or `None` for any other request. */
const eligible = (url: URL) => {
  if (url.searchParams.get("snapshot") !== "materialized") return Option.none();
  const query = queryParser.parse(url);

  if (!query.ok) return Option.none();
  const longPoll = query.live === "long-poll";

  // A long poll without an offset is a bad request, which the ordinary read answers.
  const start = query.offset === "-1" || (query.offset === undefined && !longPoll);

  return start && (query.live === undefined || longPoll)
    ? Option.some({ longPoll, cursor: query.cursor })
    : Option.none();
};

/**
 * The State messages of a snapshot. An upsert has the fields that `StreamAddress.state` writes,
 * in the same order.
 */
const encode = (rows: StateSnapshot["rows"]): string =>
  JSON.stringify([
    DurableState.snapshotStart(),
    ...Array.map(rows, ({ type, key, value }) => ({
      type,
      key,
      value,
      headers: { operation: "upsert" },
    })),
    DurableState.snapshotEnd(),
  ]);

/** The first snapshot that a source gives. A source that fails is logged and skipped. */
const fromSources = <R>(sources: ReadonlyArray<SnapshotSource<R>>, id: StreamId) =>
  Effect.gen(function* () {
    for (const source of sources) {
      const found = yield* source
        .snapshot(id)
        .pipe(
          Effect.catch((fault) =>
            Effect.as(
              Effect.logWarning(
                `The snapshot of stream ${id} failed. An ordinary read answers the request`,
                fault,
              ),
              Option.none<StateSnapshot>(),
            ),
          ),
        );

      if (Option.isSome(found)) return found;
    }

    return Option.none<StateSnapshot>();
  });

/**
 * Answer a `snapshot=materialized` read from the start. `None` sends the request to the ordinary
 * read: no source has a snapshot, the request asks for something else, or the stream cannot be
 * read, so that the ordinary read gives the error.
 */
export const readSnapshot = Effect.fnUntraced(function* <R>(
  sources: ReadonlyArray<SnapshotSource<R>>,
  reader: Reader<StreamsFault>,
  id: StreamId,
  url: URL,
  requestHeaders: Headers,
  visibility: "private" | "public",
) {
  const request = eligible(url);

  if (Array.isReadonlyArrayEmpty(sources) || Option.isNone(request)) return Option.none<Response>();

  // This read of the tail finds a missing or removed stream before any source runs, and renews a
  // sliding TTL as the ordinary read does.
  const tail = yield* Effect.option(
    reader.read(id, { offset: "now", touch: touchHeader(requestHeaders) }),
  );

  if (Option.isNone(tail)) return Option.none<Response>();
  const found = yield* fromSources(sources, id);

  if (Option.isNone(found)) return Option.none<Response>();
  const { offset, rows } = found.value;
  const etag = Etags.forSnapshot(url.pathname, offset);
  const cacheControl = `${visibility}, no-cache`;

  if (requestHeaders.get("if-none-match") === etag)
    return Option.some(Responses.empty(304, { etag, "cache-control": cacheControl }));

  const headers = new Headers({
    "content-type": tail.value.contentType,
    "stream-next-offset": offset,
    "stream-up-to-date": "true",
    "cache-control": cacheControl,
    etag,
  });

  if (request.value.longPoll) {
    const now = yield* Clock.currentTimeMillis;
    const random = yield* Random.next;
    headers.set(
      "stream-cursor",
      generateCursor({ now: () => now }, request.value.cursor, () => random),
    );
  }

  return Option.some(new Response(encode(rows), { headers }));
});
