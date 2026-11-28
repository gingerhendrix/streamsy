import { vi } from "@effect/vitest";
import { Effect } from "effect";
import * as Snapshot from "../../src/snapshot.ts";

/**
 * Replaces `copySnapshot` for the current test scope. `runOnce` calls it through
 * the module binding, so the snapshot callback stays real and only the SQL page
 * source changes. The scope restores the original.
 */
export const replaceCopySnapshot = (implementation: typeof Snapshot.copySnapshot) =>
  Effect.acquireRelease(
    Effect.sync(() => vi.spyOn(Snapshot, "copySnapshot").mockImplementation(implementation)),
    (copy) => Effect.sync(() => copy.mockRestore()),
  );
