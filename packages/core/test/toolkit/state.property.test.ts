import { describe, expect, it } from "@effect/vitest";
import { Arbitrary, Array, Effect, Record, Schema } from "effect";
import * as DurableState from "../../src/toolkit/durable-state.ts";
import * as StreamAddress from "../../src/toolkit/address.ts";

// `issue` keys are numbers and `comment` keys are strings, so one State key names a row of each.
const address = StreamAddress.state("properties", {
  collections: {
    issue: { schema: Schema.Struct({ id: Schema.Finite, title: Schema.String }), key: "id" },
    comment: {
      schema: Schema.Struct({ id: Schema.String, votes: Schema.FiniteFromString }),
      key: "id",
    },
  },
});

type Event = DurableState.CollectionsEvent<typeof address.collections>;

type State = DurableState.Materialized<typeof address.collections>;

/** A fixed seed keeps CI repeatable. */
const checks = { seed: "streamsy-state", runs: 300, size: 40, maxShrinks: 1000 };

const int = (maximum: number) =>
  Arbitrary.schema(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum })));

const boolean = Arbitrary.schema(Schema.Boolean);

const stepFields = {
  op: int(19),
  comment: boolean,
  id: int(2),
  value: int(99),
  title: Arbitrary.schema(Schema.String),
};

/** One entry. A smaller `op` is a simpler entry, so a failure shrinks to upserts. */
const entry = Arbitrary.map(
  Arbitrary.all(stepFields),
  ({ op, comment, id, value, title }): DurableState.Entry<typeof address.collections> => {
    if (op <= 8)
      return comment
        ? DurableState.upsert("comment", { id: `${id}`, votes: value })
        : DurableState.upsert("issue", { id, title });

    if (op <= 13) return DurableState.remove(comment ? "comment" : "issue", id);

    if (op <= 16) return DurableState.snapshotStart();

    return op <= 18 ? DurableState.snapshotEnd() : DurableState.reset();
  },
);

/** A history in batches. Each step says whether a batch ends after it. */
const inputs = {
  batches: Arbitrary.map(
    Arbitrary.array(Arbitrary.all([entry, boolean]), { maxLength: 40 }),
    (steps) => {
      const batches: Array<Array<Event>> = [[]];

      for (const [change, cut] of steps) {
        batches.at(-1)?.push(...DurableState.changes(address, [change]));

        if (cut) batches.push([]);
      }

      return batches;
    },
  ),
};

const empty = DurableState.materialized(address);

const fold = (batches: ReadonlyArray<ReadonlyArray<Event>>): State => {
  let state = empty;

  for (const batch of batches) state = DurableState.materialize(state, batch);

  return state;
};

/** The index of the last event that `matches`, or `-1`. */
const lastIndex = (events: ReadonlyArray<Event>, matches: (event: Event) => boolean): number => {
  for (let index = events.length - 1; index >= 0; index--) {
    const event = events[index];

    if (event !== undefined && matches(event)) return index;
  }

  return -1;
};

const controlOf = (event: Event | undefined) =>
  event !== undefined && "control" in event.headers ? event.headers.control : undefined;

/**
 * The protocol rules, read from the whole history and without a fold. After the last reset, a key
 * has a row when its last change is an upsert that comes after the start of every complete
 * snapshot. A snapshot is complete when its start and its end have no other control between them.
 */
const expected = (history: ReadonlyArray<Event>) => {
  const events = history.slice(lastIndex(history, (event) => controlOf(event) === "reset") + 1);
  let complete = -1;

  for (const [end, event] of events.entries()) {
    if (controlOf(event) !== "snapshot-end") continue;

    const start = lastIndex(events.slice(0, end), (prior) => controlOf(prior) !== undefined);

    if (controlOf(events[start]) === "snapshot-start") complete = start;
  }

  const control = lastIndex(events, (event) => controlOf(event) !== undefined);
  const open = controlOf(events[control]) === "snapshot-start" ? control : undefined;

  const rows = { issue: new Map<string, unknown>(), comment: new Map<string, unknown>() };
  let named = 0;

  for (const type of ["issue", "comment"] as const) {
    for (const key of ["0", "1", "2"]) {
      const index = lastIndex(
        events,
        (event) => "key" in event && event.type === type && event.key === key,
      );

      const change = events[index];

      if (change === undefined || !("value" in change)) continue;

      if (index > complete) rows[type].set(key, change.value);

      if (open !== undefined && index > open) named += 1;
    }
  }

  return { rows, named: open === undefined ? undefined : named };
};

const copy = (state: State) => ({
  rows: Record.map(state.rows, (table: ReadonlyMap<string, unknown>) => new Map(table)),
  snapshot: state.snapshot === undefined ? undefined : new Set(state.snapshot),
});

describe("materialize", () => {
  it.prop(
    "gives the rows that the State protocol rules give for the whole history",
    inputs,
    ({ batches }) => {
      const history = Array.flatten(batches);
      const state = DurableState.materialize(empty, history);
      const { rows, named } = expected(history);

      expect(state.rows).toEqual(rows);
      expect(state.snapshot?.size).toBe(named);
    },
    { arbitrary: checks },
  );

  it.prop(
    "gives the same state however a history is split into batches",
    inputs,
    ({ batches }) => {
      const history = Array.flatten(batches);
      const whole = DurableState.materialize(empty, history);

      expect(fold(batches)).toEqual(whole);
      expect(fold(Array.map(history, (event) => [event]))).toEqual(whole);
    },
    { arbitrary: checks },
  );

  it.prop(
    "does not change its input, and keeps the table of a collection that a batch does not name",
    inputs,
    ({ batches }) => {
      const kept: Array<readonly [State, ReturnType<typeof copy>]> = [];
      let state = empty;

      for (const batch of batches) {
        kept.push([state, copy(state)]);
        const after = DurableState.materialize(state, batch);

        for (const type of ["issue", "comment"] as const) {
          const touched = Array.some(batch, (event) => !("type" in event) || event.type === type);

          if (!touched) expect(after.rows[type]).toBe(state.rows[type]);
        }

        state = after;
      }

      for (const [given, before] of kept) expect(copy(given)).toEqual(before);
    },
    { arbitrary: checks },
  );

  it.prop(
    "gives the same state for events that went over the wire, where any writer's upsert is one",
    { ...inputs, operation: Arbitrary.schema(Schema.Literals(["upsert", "insert", "update"])) },
    ({ batches, operation }) => {
      const received = Array.map(batches, (batch) =>
        Array.map(batch, (event) => {
          const text = String(Schema.encodeSync(address.codec)(event));

          // Quotes inside a JSON string are escaped, so this matches only the header.
          return Schema.decodeSync(address.codec)(
            text.replace('"operation":"upsert"', `"operation":"${operation}"`),
          );
        }),
      );

      expect(fold(received)).toEqual(fold(batches));
    },
    { arbitrary: checks },
  );

  it.effect("the generated histories reach each case", () =>
    Effect.gen(function* () {
      const seen = {
        "upsert issue": 0,
        "upsert comment": 0,
        "overwrite of a row": 0,
        "delete of an issue": 0,
        "delete of a comment": 0,
        "delete inside a snapshot": 0,
        "reset of rows": 0,
        "reset inside a snapshot": 0,
        "snapshot-end that drops a row": 0,
        "snapshot-end that keeps a row": 0,
        "snapshot-end with no snapshot": 0,
        "restart of an open snapshot": 0,
        "open snapshot at a batch end": 0,
        "one key in both collections": 0,
      };

      const result = yield* Arbitrary.checkEffect(
        Arbitrary.all(inputs),
        ({ batches }) => {
          const rows = new Set<string>();
          let named: Set<string> | undefined;

          for (const batch of batches) {
            for (const event of batch) {
              if (DurableState.isControl(event)) {
                const control = event.headers.control;

                if (control === "reset") {
                  if (rows.size > 0) seen["reset of rows"] += 1;

                  if (named !== undefined) seen["reset inside a snapshot"] += 1;
                  rows.clear();
                  named = undefined;
                } else if (control === "snapshot-start") {
                  if (named !== undefined) seen["restart of an open snapshot"] += 1;
                  named = new Set();
                } else if (named === undefined) seen["snapshot-end with no snapshot"] += 1;
                else {
                  for (const row of rows) {
                    if (named.has(row)) seen["snapshot-end that keeps a row"] += 1;
                    else {
                      seen["snapshot-end that drops a row"] += 1;
                      rows.delete(row);
                    }
                  }

                  named = undefined;
                }

                continue;
              }

              const row = `${event.type} ${event.key}`;

              if (DurableState.isUpsert(event)) {
                seen[`upsert ${event.type}`] += 1;

                if (rows.has(row)) seen["overwrite of a row"] += 1;
                rows.add(row);
                named?.add(row);

                if (rows.has(`issue ${event.key}`) && rows.has(`comment ${event.key}`))
                  seen["one key in both collections"] += 1;
              } else if (rows.delete(row)) {
                seen[event.type === "issue" ? "delete of an issue" : "delete of a comment"] += 1;

                if (named?.delete(row) === true) seen["delete inside a snapshot"] += 1;
              }
            }

            if (named !== undefined) seen["open snapshot at a batch end"] += 1;
          }

          return true;
        },
        checks,
      );

      expect(result._tag).toBe("Passed");
      expect(Record.filter(seen, (count) => count < 10)).toEqual({});
    }),
  );
});
