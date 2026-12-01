import type { StartOffset } from "../protocol/options.ts";
import type { StreamsyOffset } from "../schema/index.ts";

/** `websocket` is a Streamsy extension. Only a host that accepts the upgrade serves it. */
export type HttpLiveMode = "long-poll" | "sse" | "websocket";

export type ReadQueryResult =
  | { ok: true; offset?: StartOffset; live?: HttpLiveMode; cursor?: string }
  | { ok: false; response: Response };

export const readQueryParser = (isValidOffset: (offset: string) => offset is StreamsyOffset) => ({
  parse(url: URL): ReadQueryResult {
    const requested = url.searchParams.get("offset") ?? undefined;
    const liveParam = url.searchParams.get("live");
    const cursor = url.searchParams.get("cursor") ?? undefined;

    const live =
      liveParam === "long-poll" || liveParam === "sse" || liveParam === "websocket"
        ? liveParam
        : undefined;

    const offset =
      requested === undefined ||
      requested === "-1" ||
      requested === "now" ||
      isValidOffset(requested)
        ? requested
        : null;

    if (offset === null) {
      return { ok: false, response: new Response("Invalid offset format", { status: 400 }) };
    }

    if (
      cursor !== undefined &&
      (!/^(0|[1-9]\d*)$/.test(cursor) ||
        !Number.isSafeInteger(Number(cursor)) ||
        Number(cursor) > Number.MAX_SAFE_INTEGER - 180)
    ) {
      return { ok: false, response: new Response("Invalid cursor", { status: 400 }) };
    }

    return { ok: true, offset, live, cursor };
  },
});
