/* oxlint-disable effecttsgo/strict-effect-provide -- The reader's Layer owns its own fetch and HTTP client. */
import { Streamsy } from "@streamsy/core";
import { RemoteStreams } from "@streamsy/core/remote";
import { Context, Effect, Layer, PubSub, Stream } from "effect";
import { FetchHttpClient } from "effect/http";
import { Workspaces } from "./workspace-views.ts";

// The services the page reads and writes through. A Subscription or a
// Command reaches the outside world only through one of these, so a test can
// swap any of them for a fake.

const unavailableStatuses = new Set([500, 502, 503, 504]);

/**
 * A fetch for the stream reader that reports when the server stops or starts
 * answering. The Vite proxy can return 500 when the upstream is down.
 * Ignore aborts when the subscription closes.
 */
export const trackedFetch = (report: (isOnline: boolean) => void): typeof globalThis.fetch => {
  let isOnline = true;

  const set = (next: boolean) => {
    if (next === isOnline) return;
    isOnline = next;
    report(next);
  };

  const tracked = (input: RequestInfo | URL, init?: RequestInit) =>
    // oxlint-disable-next-line effecttsgo/global-fetch -- The stream client requires native Response and AbortSignal behavior from its fetch adapter.
    globalThis.fetch(input, init).then(
      (response) => {
        set(!unavailableStatuses.has(response.status));

        return response;
      },
      (error) => {
        if (!init?.signal?.aborted) set(false);
        throw error;
      },
    );

  // oxlint-disable-next-line effecttsgo/global-fetch -- Preserve runtime-specific properties of the wrapped fetch.
  return Object.assign(tracked, globalThis.fetch);
};

/** Whether the stream reader reaches the server. Emits each change, starting online. */
export class Connection extends Context.Service<
  Connection,
  { readonly changes: Stream.Stream<boolean> }
>()("IssueTrackerDemoEffectUi/Connection") {
  /** A Connection that never changes, for a reader that is not over HTTP. */
  static readonly layerAlwaysOnline = Layer.succeed(this, { changes: Stream.empty });
}

/**
 * The workspace reader over HTTP: `RemoteStreams` for `Workspaces` at
 * `baseUrl`, on a fetch that feeds `Connection`. Built once per mount and
 * shared by every workspace the page opens.
 */
export const layerRemote = (baseUrl: string) =>
  Effect.gen(function* () {
    const reports = yield* PubSub.unbounded<boolean>({ replay: 1 });

    const fetch = trackedFetch((isOnline) => {
      PubSub.publishUnsafe(reports, isOnline);
    });

    // `fresh`: the entry provides `FetchHttpClient.layer` too, and a shared,
    // memoised copy would be built without the tracked fetch.
    const streams = RemoteStreams.layer(Streamsy.group(Workspaces), { baseUrl }).pipe(
      Layer.provide(Layer.fresh(FetchHttpClient.layer)),
      Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetch)),
    );

    return Layer.merge(streams, Layer.succeed(Connection, { changes: Stream.fromPubSub(reports) }));
  }).pipe(Layer.unwrap);

/** The reader for the page's own origin, `/streams`. Reads `window` when the Layer is built. */
export const layerBrowser = Layer.unwrap(
  Effect.sync(() => layerRemote(new URL("/streams", window.location.origin).href)),
);

/** Where the page is, and a full navigation to another page. */
export class PageLocation extends Context.Service<
  PageLocation,
  {
    readonly href: Effect.Effect<string>;
    readonly load: (href: string) => Effect.Effect<void>;
  }
>()("IssueTrackerDemoEffectUi/PageLocation") {
  static readonly layerBrowser = Layer.succeed(this, {
    href: Effect.sync(() => window.location.href),
    load: (href) =>
      Effect.sync(() => {
        window.location.assign(href);
      }),
  });
}
