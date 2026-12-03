import { Placement } from "@streamsy/cloudflare";

export const byStreamOptions = {
  prefix: "/streams",
  placement: Placement.byStream(),
} as const;

export const byKeyOptions = {
  prefix: "/streams",
  placement: Placement.byKey((streamPath: string) => streamPath.split("/", 1)[0] ?? ""),
} as const;
