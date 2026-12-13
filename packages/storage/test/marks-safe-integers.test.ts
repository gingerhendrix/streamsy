import { expect, layer } from "@effect/vitest";
import { Effect, Option, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import { SqlClient } from "effect/sql";
import { BunStorage } from "@streamsy/storage/bun";
import { currentMarks } from "./support/owner-parts.ts";

class Notes extends Streamsy.json<Notes>()("MarksSafeIntegers/Notes", "notes", {
  schema: Schema.String,
}) {}

// The app's SafeIntegers setting applies to its own queries, not to the marks store's reads.
layer(BunStorage.layer(Streamsy.group(Notes), { client: { filename: ":memory:" } }))((it) => {
  it.effect("projection marks read as numbers when the fiber sets SafeIntegers", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      expect(yield* sql<{ readonly n: bigint }>`SELECT 1 AS n`).toEqual([{ n: 1n }]);
      const marks = yield* currentMarks;
      yield* marks.mark("projection", ["a", "b", "c"]).pipe(Effect.orDie);
      yield* marks.mark("projection", ["a"]).pipe(Effect.orDie);
      yield* marks.sleep("projection", "b", 1, 5_000);
      yield* marks.fail("projection", "c", {
        attempts: 2,
        failure: { at: 1_000, reason: Option.some("boom"), message: "failed" },
        dueAt: Option.some(3_000),
      });

      expect(yield* marks.nextDue("projection")).toEqual(Option.some(0));
      expect(yield* marks.summary("projection", 2_000)).toEqual({
        fresh: 1,
        sleeping: 1,
        retryDue: 0,
        backingOff: 1,
        stopped: 0,
        nextDueAt: Option.some(0),
      });

      const read = yield* marks.read("projection", ["a", "b", "c"]);
      expect(read.get("a")).toEqual({
        params: "a",
        seq: 2,
        attempts: 0,
        dueAt: 0,
        wakeAt: Option.none(),
        stopped: false,
        failure: Option.none(),
      });
      expect(read.get("b")?.wakeAt).toEqual(Option.some(5_000));
      expect(read.get("c")).toMatchObject({ seq: 1, attempts: 2, dueAt: 3_000 });
      expect(read.get("c")?.failure).toEqual(
        Option.some({ at: 1_000, reason: Option.some("boom"), message: "failed" }),
      );
    }).pipe(Effect.provideService(SqlClient.SafeIntegers, true)),
  );
});
