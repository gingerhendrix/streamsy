import { Streamsy } from "@streamsy/core";
import { ObjectLink, Placement } from "@streamsy/serve/cloudflare";
import { Files, FolderFrontier } from "../server/streams.ts";
import { placement } from "./placement.ts";

/** Folder objects append frontier rows to the index object, which owns the frontier stream. */
export const frontierLink = ObjectLink.make({
  group: Streamsy.group(FolderFrontier),
  prefix: "/__wake",
  placement: Placement.byKey(() => "index"),
  // The index object creates the one frontier stream at start.
  access: "append",
});

/** Internal protocol reads preserve missing/gone outcomes for the projection kernel. */
export const filesLink = ObjectLink.make({
  group: Streamsy.group(Files),
  prefix: "/__files",
  placement,
  access: "read",
});
