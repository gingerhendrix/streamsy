import { Array } from "effect";
import { HttpClientRequest } from "effect/http";
import type { AppendOptions, CreateOptions, ReadOptions, ReadNextOptions } from "@streamsy/core";

export interface Options {
  readonly baseUrl: string;
  /**
   * Sent on every HTTP request. In websocket mode they are also sent on the
   * socket handshake, which needs a constructor that accepts handshake headers.
   */
  readonly headers?: Readonly<Record<string, string>>;
  /** Transport for live reads. Defaults to long-poll. */
  readonly live?: "long-poll" | "sse" | "websocket";
  /**
   * Append features that the server enforces. Each flag defaults to `true`,
   * because the expected server is a Streamsy server. Set a flag to `false`
   * for a server that ignores its headers, so the append fails locally
   * instead of reaching the server without the check.
   */
  readonly capabilities?: Capabilities;
  /**
   * Add `snapshot=materialized` to every read from the start. A server with a source for a State
   * stream then answers with its current rows in place of its history. Another server ignores it.
   * Use it for readers that keep rows, not for ones that handle each change.
   */
  readonly snapshot?: "materialized";
}

/** Append features that the server enforces. Each defaults to `true`. */
export interface Capabilities {
  readonly expectedOffset?: boolean;
  readonly producer?: boolean;
}

/** The capabilities in effect: each flag is on unless it is `false`. */
export const capabilities = (options: Options): Required<Capabilities> => ({
  expectedOffset: options.capabilities?.expectedOffset !== false,
  producer: options.capabilities?.producer !== false,
});

// `Stream-Touch: false` is a Streamsy extension. A server that ignores it renews the TTL.
const readHeaders = (touch: boolean | undefined): Record<string, string> =>
  touch === false ? { "stream-touch": "false" } : {};

interface ReadQuery {
  offset: string;
  snapshot?: "materialized";
}

interface NextQuery extends ReadQuery {
  live: string;
  cursor?: string;
}

export function requests(options: Options) {
  const base = new URL(options.baseUrl);

  if (
    !/^https?:$/.test(base.protocol) ||
    base.search ||
    base.hash ||
    base.username ||
    base.password
  )
    throw new TypeError("baseUrl must be an HTTP(S) URL without credentials, query or fragment");
  const prefix = base.pathname.replace(/\/$/, "") + "/";

  const url = (id: string) => {
    // IDs are canonical HTTP path identities: reject ambiguous URL normalization.
    if (
      !id ||
      Array.some(id.split("/"), (part) => !part || part === "." || part === "..") ||
      /[%?#\\]/.test(id)
    )
      throw new TypeError("Stream ID must be a canonical relative path");
    const target = new URL(base);
    target.pathname = prefix + id;

    if (target.pathname !== prefix + id) throw new TypeError("Stream ID must be URL-safe");

    return target.href;
  };

  const make = (
    method: "HEAD" | "GET" | "PUT" | "POST" | "DELETE",
    id: string,
    headers: Record<string, string> = {},
  ) =>
    HttpClientRequest.make(method)(url(id), {
      headers: { ...options.headers, ...headers, "cache-control": "no-cache" },
    });

  /** The query of a read at `offset`, with the snapshot parameter when it reads from the start. */
  const from = (offset: string): ReadQuery =>
    options.snapshot !== undefined && offset === "-1"
      ? { offset, snapshot: options.snapshot }
      : { offset };

  return {
    head: (id: string) => make("HEAD", id),
    remove: (id: string) => make("DELETE", id),
    read: (id: string, input: ReadOptions = {}) => {
      const params = from(input.offset ?? "-1");

      return HttpClientRequest.setUrlParams(make("GET", id, readHeaders(input.touch)), params);
    },
    readNext: (id: string, input: ReadNextOptions) => {
      // Websocket mode falls back to long-poll over HTTP, which has no upgrade.
      const params: NextQuery = {
        ...from(input.offset),
        live: options.live === "sse" ? "sse" : "long-poll",
      };

      if (input.cursor !== undefined) params.cursor = input.cursor;

      return HttpClientRequest.setUrlParams(make("GET", id, readHeaders(input.touch)), params);
    },
    /** The `live=websocket` URL of a stream: `ws:` or `wss:` for `http:` or `https:`. */
    socketUrl: (id: string, input: ReadNextOptions) => {
      const target = new URL(url(id));
      target.protocol = target.protocol === "https:" ? "wss:" : "ws:";
      target.searchParams.set("offset", input.offset);
      target.searchParams.set("live", "websocket");

      if (input.cursor !== undefined) target.searchParams.set("cursor", input.cursor);

      return target.href;
    },
    create: (id: string, input: CreateOptions = {}) => {
      const headers: Record<string, string> = {};

      if (input.contentType !== undefined) headers["content-type"] = input.contentType;

      if (input.ttlSeconds !== undefined) headers["stream-ttl"] = String(input.ttlSeconds);

      if (input.expiresAt !== undefined) headers["stream-expires-at"] = input.expiresAt;

      if (input.closed) headers["stream-closed"] = "true";

      if (input.forkedFrom !== undefined)
        headers["stream-forked-from"] = new URL(url(input.forkedFrom)).pathname;

      if (input.forkOffset !== undefined) headers["stream-fork-offset"] = input.forkOffset;

      if (input.forkSubOffset !== undefined)
        headers["stream-fork-sub-offset"] = String(input.forkSubOffset);
      const request = make("PUT", id, headers);

      return input.initialData === undefined
        ? request
        : HttpClientRequest.bodyUint8Array(request, input.initialData, input.contentType);
    },
    append: (id: string, input: AppendOptions) => {
      const headers: Record<string, string> = {};

      if (input.seq !== undefined) headers["stream-seq"] = input.seq;

      if (input.expectedOffset !== undefined)
        headers["stream-expected-offset"] = input.expectedOffset;

      if (input.close) headers["stream-closed"] = "true";

      if (input.producer) {
        headers["producer-id"] = input.producer.producerId;
        headers["producer-epoch"] = String(input.producer.producerEpoch);
        headers["producer-seq"] = String(input.producer.producerSeq);
      }

      return HttpClientRequest.bodyUint8Array(
        make("POST", id, headers),
        input.data,
        input.contentType,
      );
    },
  };
}
