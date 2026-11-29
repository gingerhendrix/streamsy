import { BrowserHost } from "@effect/ui/html";
import { BrowserCrypto, BrowserKeyValueStore, Clipboard } from "@effect/platform-browser";
import { Effect, Layer } from "effect";
import { FetchHttpClient } from "effect/http";
// The base app's stylesheet. The view uses the base app's markup and class names.
import "issue-tracker-demo/src/styles/globals.css";
import { readDisplayName } from "./command.ts";
import { workspaceFromSearch } from "./domain/links.ts";
import { IssueTrackerPage } from "./page.ts";
import { PageLocation } from "./services.ts";

// The entry provides only browser platform services. The page provides its
// own Commands and the workspace reader.

/** Read once per page load: switching workspace is a full navigation. */
const Main = Layer.unwrap(
  Effect.gen(function* () {
    const workspaceId = yield* Effect.sync(() => workspaceFromSearch(window.location.search));
    const initialDisplayName = yield* readDisplayName;
    const root = yield* Effect.sync(() => document.getElementById("root"));

    if (root === null) return yield* Effect.die("The page has no #root element");

    return BrowserHost.mount(IssueTrackerPage, { workspaceId, initialDisplayName }, root);
  }),
).pipe(
  Layer.provide([
    FetchHttpClient.layer,
    BrowserCrypto.layerSecureRandom,
    BrowserKeyValueStore.layerLocalStorage,
    Clipboard.layer,
    PageLocation.layerBrowser,
  ]),
);

Layer.launch(Main).pipe(Effect.runFork);
