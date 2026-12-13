// The accepted storage contract explicitly names StorageShape.
/* oxlint-disable anti-slop/no-shape-in-symbol-names */
import { Effect } from "effect";
import { StreamIdAttribute } from "../internal/span-attributes.ts";
import type { StreamId } from "../schema/index.ts";
import type { StorageShape } from "../storage/storage.ts";

/**
 * Internal: the span of a protocol operation on one stream, for an `Effect.fnUntraced` body
 * whose first two arguments are the storage and the stream id. The span starts with the
 * stream id, so an interrupt before the body's first step still ends a span that carries it.
 */
export const streamSpan = (name: string) =>
  Effect.withSpan(name, (_storage: StorageShape, id: StreamId) => ({
    attributes: { [StreamIdAttribute]: id },
  }));
