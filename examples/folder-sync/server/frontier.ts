import { Projection } from "@streamsy/projection";
import { Files, FolderKey, FolderFrontier } from "./streams.ts";

/** Each folder's `Files` writes give one upsert in the deployment's one frontier stream. */
export const filesFrontier = Projection.frontier({
  id: "files-wake",
  params: { folderId: FolderKey },
  input: Files,
  output: FolderFrontier,
});

/**
 * Run `filesFrontier` after each local `Files` commit. Build it with the storage
 * layer, so that it subscribes before the first write. The pending mark lets a
 * restart produce a frontier row that a stop left behind.
 */
export const FrontierLive = Projection.attach(filesFrontier, { durable: true });
