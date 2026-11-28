// The data helpers of harness.ts without its Effect UI imports.
import { DurableState } from "@streamsy/core";
import { Effect } from "effect";
import type { Issue } from "./schema.ts";
import type { startServer } from "./server.ts";

export type Server = Effect.Success<ReturnType<typeof startServer>>;

export const project = (id: string) =>
  DurableState.upsert(
    "project",
    { id, name: id, description: "", createdAt: "2026-01-01" },
    { headers: { txid: `seed-${id}` } },
  );

export const issue = (id: string, projectId: string, status: Issue["status"] = "open"): Issue => ({
  id,
  projectId,
  title: id,
  status,
  createdAt: "2026-01-01",
  updatedAt: "2026-01-01",
});

export const issueEntry = (i: Issue, txid: string) =>
  DurableState.upsert("issue", i, { headers: { txid } });

export const realSleep = (ms: number) => Effect.sleep(ms);
