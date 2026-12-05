import { Placement } from "@streamsy/cloudflare";
import { Awareness, AwarenessIndex, Snapshots, Updates } from "./streams.ts";

/** One object owns every stream of a document. */
export const placement = Placement.byRoute([
  Placement.rule({ stream: Updates, owner: ({ document }) => document }),
  Placement.rule({ stream: Snapshots, owner: ({ document }) => document }),
  Placement.rule({ stream: Awareness, owner: ({ document }) => document }),
  Placement.rule({ stream: AwarenessIndex, owner: ({ document }) => document }),
]);
