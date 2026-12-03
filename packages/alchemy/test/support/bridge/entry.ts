// The virtual entry that `@alchemy.run/cloudflare` generates for a Worker
// (Workers/Sources/Rolldown.js), with this folder's worker as its entrypoint.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { makeDurableObjectBridge, makeWorkerBridge } from "@alchemy.run/cloudflare/Bridge";
import entrypoint from "./worker.ts";

const meta = { entrypoint, stack: { name: "streamsy-bridge-test", stage: "local" } };

// SAFETY: these are the generated entry's arguments; it passes them untyped too.
// oxlint-disable-next-line typescript/no-unsafe-type-assertion, typescript/no-explicit-any -- see SAFETY.
export default makeWorkerBridge(WorkerEntrypoint as any, meta);

// SAFETY: as above, the generated entry passes the platform class untyped.
// oxlint-disable-next-line typescript/no-unsafe-type-assertion, typescript/no-explicit-any -- see SAFETY.
const DurableObjectBridge = makeDurableObjectBridge(DurableObject as any, meta as any);

export class Streams extends DurableObjectBridge("Streams") {}
