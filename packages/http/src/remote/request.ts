import { Array } from "effect";
import { HttpClientRequest } from "effect/http";
import type { AppendOptions, CreateOptions, ReadOptions, ReadNextOptions } from "@streamsy/core";

export interface Options {
  readonly baseUrl: string;
  readonly headers?: Readonly<Record<string, string>>;
  /** Transport for live reads. Defaults to long-poll. */
  readonly live?: "long-poll" | "sse";
  /**
   * Explicit deployment contract, never inferred from a successful append.
   * `"streamsy"` states that the server is a Streamsy server and turns on
   * both `expectedOffset` and `producer`. Defaults to neither.
   */
  readonly capabilities?: "streamsy" | Capabilities;
}

/** Append features that the server enforces. */
export interface Capabilities {
  readonly expectedOffset?: boolean;
  readonly producer?: boolean;
}

/** The capabilities that `options.capabilities` turns on. */
export const capabilities = (options: Options): Required<Capabilities> =>
  options.capabilities === "streamsy"
    ? { expectedOffset: true, producer: true }
    : {
        expectedOffset: options.capabilities?.expectedOffset === true,
        producer: options.capabilities?.producer === true,
      };

interface ReadQuery {
  offset: string;
}

interface NextQuery {
  offset: string;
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

  return {
    head: (id: string) => make("HEAD", id),
    remove: (id: string) => make("DELETE", id),
    read: (id: string, input: ReadOptions = {}) => {
      const params: ReadQuery = { offset: input.offset ?? "-1" };

      return HttpClientRequest.setUrlParams(make("GET", id), params);
    },
    readNext: (id: string, input: ReadNextOptions) => {
      const params: NextQuery = {
        offset: input.offset,
        live: options.live ?? "long-poll",
      };

      if (input.cursor !== undefined) params.cursor = input.cursor;

      return HttpClientRequest.setUrlParams(make("GET", id), params);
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
