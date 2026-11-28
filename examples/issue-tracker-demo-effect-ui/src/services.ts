import { RemoteStreams } from "@streamsy/core/remote";
import { Context, Effect, Layer } from "effect";
import { workspaceStreams } from "./workspace-views.ts";

/** The page follows the workspace over the default long-poll transport. */
export const layerRemote = (baseUrl: string) => RemoteStreams.layer(workspaceStreams, { baseUrl });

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
