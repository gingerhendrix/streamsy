import { DurableState } from "@streamsy/core";
import { Projection, StateTable } from "@streamsy/projection";
import { Schema } from "effect";
import { File, isTombstone, type FileValue, type Head } from "./domain.ts";
import { isUpsert, type FileMessage } from "./messages.ts";
import { Files, FolderKey } from "./streams.ts";

/** The retry memory keeps the answers of this many changes in each folder. */
export const RETRY_MEMORY = 1024;

/**
 * The last change of each path in a folder: a live file or a tombstone. A row
 * holds metadata only. The content is in the blob store under `hash`. The rows
 * lag the stream until `sync`. `StateTable.migrate` must run first.
 */
export const filesTable = StateTable.define(Files);

/** One landed change in the retry memory. A tombstone has no hash. */
export const Landed = Schema.Struct({
  path: Schema.String,
  version: File.fields.version,
  parent: File.fields.parent,
  hash: Schema.NullOr(File.fields.hash),
});

export type Landed = typeof Landed.Type;

/**
 * What a write needs and `filesTable` does not hold. A table row has no txid,
 * because the txid is a change header.
 *
 * - `last` is the highest version in the folder.
 * - `recent` maps the txid of each of the last `RETRY_MEMORY` changes to its answer,
 *   oldest first. It stops a retry from landing a second time.
 */
export const FolderLog = Schema.Struct({
  last: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  recent: Schema.ReadonlyMap(Schema.String, Landed),
});

export type FolderLog = typeof FolderLog.Type;

export const emptyLog = (): FolderLog => ({ last: 0, recent: new Map() });

/**
 * The head of a live row. The txid is absent when the change that wrote the row
 * has left the retry memory.
 */
export const headOf = (log: FolderLog, { version, parent, hash }: File): Head => {
  const head = { version, parent, hash };

  for (const [txid, landed] of log.recent) if (landed.version === version) return { ...head, txid };

  return head;
};

/** The live file of a row, or `undefined` for a missing path or a tombstone. */
export const liveFile = (row: FileValue | undefined) =>
  row === undefined || isTombstone(row) ? undefined : row;

/**
 * One change applied to the log. A reset keeps `last` and `recent`, so a version
 * is never given twice and a retry of a write from before the reset does not land
 * again. The projection decodes a new map for every page, so the fold owns the
 * map and changes it in place.
 */
export const applyFileMessage = (log: FolderLog, message: FileMessage): FolderLog => {
  // A plain State delete has no version. The owner never writes one.
  if (DurableState.isControl(message) || !isUpsert(message)) return log;
  const { headers, value } = message;
  // Every owner append stamps a txid. Only a change that the owner did not write lacks
  // one, and its answer is keyed by its version.
  const txid = headers.txid ?? String(value.version);
  const recent = log.recent instanceof Map ? log.recent : new Map(log.recent);
  // A txid that fell out of the memory and landed again moves to the newest place.
  recent.delete(txid);
  recent.set(txid, {
    path: message.key,
    version: value.version,
    parent: value.parent,
    hash: isTombstone(value) ? null : value.hash,
  });

  for (const oldest of recent.keys()) {
    if (recent.size <= RETRY_MEMORY) break;
    recent.delete(oldest);
  }

  return { last: Math.max(log.last, value.version), recent };
};

/**
 * The log at the tail of one folder's `Files` stream. Writes fold the checkpoint
 * and the tail in memory. A checkpoint that lags the tail is safe.
 */
export const folderLog = Projection.fold({
  id: "folder-sync-log",
  params: { folderId: FolderKey },
  inputs: { files: Files },
  // The JSON codec stores the map as an array of [key, value] pairs, in insertion order.
  state: { schema: Schema.toCodecJson(FolderLog), initial: emptyLog },
  fold: (log, { item }) => applyFileMessage(log, item),
});
