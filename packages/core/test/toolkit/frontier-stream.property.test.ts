import { expect, it } from "@effect/vitest";
import { Arbitrary, Array, Effect, Record, Schema } from "effect";
import { Frontier, Offset, StreamId, StreamsyOffset } from "../../src/index.ts";
import * as DurableState from "../../src/toolkit/durable-state.ts";

/** A fixed seed keeps CI repeatable. */
const checks = { seed: "streamsy-frontier", runs: 300, size: 40, maxShrinks: 1000 };

const int = (maximum: number) =>
  Arbitrary.schema(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum })));

const boolean = Arbitrary.schema(Schema.Boolean);

const streams = ["a", "b", "c", "d", "e"] as const;

const offsetAt = (n: number): Offset =>
  StreamsyOffset.make(`${`${n}`.padStart(16, "0")}_${"0".repeat(16)}`);

const row = (stream: string, offset: string, closed: boolean): Frontier.Event => ({
  type: "stream",
  key: stream,
  value: closed ? { stream, offset, closed: true } : { stream, offset },
  headers: { operation: "upsert" },
});

const step = Arbitrary.all({
  op: int(19),
  stream: Arbitrary.schema(Schema.Literals(streams)),
  advance: int(2),
  cut: boolean,
});

type Step = typeof step extends Arbitrary.Arbitrary<infer A> ? A : never;

interface Cursor {
  readonly offset: string;
  readonly closed: boolean;
}

type Cursors = ReadonlyMap<string, Cursor>;

/** What a consumer must hold after the events so far, and the streams of an open snapshot. */
interface Model {
  readonly cursors: Map<string, Cursor>;
  open: Set<string> | undefined;
}

/**
 * The state rules of a frontier stream, one event at a time. A cursor is the highest position
 * reported since its stream was last removed. A saved cursor can be ahead of the rows.
 */
const applyEvent = (model: Model, event: Frontier.Event): void => {
  if (DurableState.isControl(event)) {
    const control = event.headers.control;

    if (control === "reset") {
      model.cursors.clear();
      model.open = undefined;
    } else if (control === "snapshot-start") model.open = new Set();
    else if (model.open !== undefined) {
      for (const stream of model.cursors.keys())
        if (!model.open.has(stream)) model.cursors.delete(stream);
      model.open = undefined;
    }

    return;
  }

  if (!DurableState.isUpsert(event)) {
    model.cursors.delete(event.key);
    model.open?.delete(event.key);

    return;
  }

  model.open?.add(event.key);
  const { offset, closed } = event.value;

  if (offset === "-1") return;
  const prior = model.cursors.get(event.key);

  model.cursors.set(event.key, {
    offset: prior !== undefined && prior.offset > offset ? prior.offset : offset,
    closed: closed === true || prior?.closed === true,
  });
};

interface History {
  readonly saved: ReadonlyMap<string, Cursor>;
  readonly batches: ReadonlyArray<ReadonlyArray<Frontier.Event>>;
}

/** Turn free choices into a history that the documented writers can produce. */
const historyOf = (positions: ReadonlyArray<number>, steps: ReadonlyArray<Step>): History => {
  const saved = new Map<string, Cursor>();

  for (const [index, position] of positions.entries()) {
    const stream = streams[index];

    if (stream !== undefined && position > 0)
      saved.set(stream, { offset: offsetAt(position), closed: false });
  }

  const model: Model = { cursors: new Map(saved), open: undefined };
  const written = new Map<string, { at: number; closed: boolean }>();
  const removed = new Set<string>();
  const retired = new Set<string>();
  const batches: Array<Array<Frontier.Event>> = [[]];

  for (const { op, stream, advance, cut } of steps) {
    let event: Frontier.Event;

    if (op <= 11) {
      // `Frontier.actions` gives no Dirty item for a removed stream id that is used again after a
      // snapshot-end in the same batch. The docs forbid that reuse, so no history has it.
      if (retired.has(stream)) continue;
      const prior = written.get(stream);

      if (op === 11 && prior === undefined) event = row(stream, "-1", false);
      else {
        // The rows of one stream never go back, and a closed stream does not move. A row that
        // goes back in a batch hides the higher row before it.
        const closed = prior?.closed === true || op === 10;
        const at = prior === undefined ? advance + 1 : prior.at + (prior.closed ? 0 : advance);
        written.set(stream, { at, closed });
        event = row(stream, offsetAt(at), closed);
      }
    } else if (op <= 14) {
      event = { type: "stream", key: stream, headers: { operation: "delete" } };
      removed.add(stream);
      written.delete(stream);
    } else if (op <= 16) event = DurableState.snapshotStart();
    else if (op <= 18) {
      event = DurableState.snapshotEnd();

      if (model.open !== undefined) {
        for (const id of removed) retired.add(id);

        for (const id of model.cursors.keys()) if (!model.open.has(id)) retired.add(id);
      }
    } else {
      event = DurableState.reset();

      for (const set of [written, removed, retired]) set.clear();
    }

    applyEvent(model, event);
    batches.at(-1)?.push(event);

    if (cut) batches.push([]);
  }

  return { saved, batches };
};

const inputs = {
  history: Arbitrary.map(
    Arbitrary.all([
      Arbitrary.array(int(4), { minLength: 5, maxLength: 5 }),
      Arbitrary.array(step, { maxLength: 40 }),
    ]),
    ([positions, steps]) => historyOf(positions, steps),
  ),
};

/** A consumer that handles each item as the reference describes, and checks each start position. */
const consume = (saved: Cursors, batches: ReadonlyArray<ReadonlyArray<Frontier.Event>>) => {
  const cursors = new Map(saved);
  let snapshot: ReadonlySet<StreamId> | undefined;

  for (const batch of batches) {
    const offsets = new Map<StreamId, Offset>();

    for (const [stream, { offset }] of cursors) {
      if (Offset.is(offset)) offsets.set(StreamId.make(stream), offset);
    }

    const next = Frontier.actions(batch, { cursors: offsets, snapshot });
    snapshot = next.snapshot;

    for (const item of next.items) {
      if (item._tag === "Reset") cursors.clear();
      else if (item._tag === "Removed") cursors.delete(item.stream);
      else if (item._tag === "Snapshot") {
        for (const stream of cursors.keys())
          if (!item.streams.has(StreamId.make(stream))) cursors.delete(stream);
      } else {
        const held = cursors.get(item.stream);
        // A read from past the consumer's own position would leave a gap. "-1" sorts first.
        expect(item.from <= (held?.offset ?? "-1")).toBe(true);

        const reached = item.from > item.offset ? item.from : item.offset;

        cursors.set(item.stream, {
          offset: reached,
          closed: item.closed || (item.from !== "-1" && held?.closed === true),
        });
      }
    }
  }

  return { cursors, open: snapshot };
};

it.prop(
  "a consumer of Frontier.actions ends with the same cursors however a history is split",
  inputs,
  ({ history: { saved, batches } }) => {
    const events = Array.flatten(batches);
    const model: Model = { cursors: new Map(saved), open: undefined };

    for (const event of events) applyEvent(model, event);

    expect(consume(saved, [events])).toEqual(model);
    expect(consume(saved, batches)).toEqual(model);
    expect(
      consume(
        saved,
        Array.map(events, (event) => [event]),
      ),
    ).toEqual(model);
  },
  { arbitrary: checks },
);

it.effect("the generated frontier histories reach each case", () =>
  Effect.gen(function* () {
    const seen = {
      "row past a saved cursor": 0,
      "row behind a saved cursor": 0,
      "row with no position": 0,
      "close that does not move": 0,
      "delete of a held stream": 0,
      "reuse of a removed stream in one batch": 0,
      "reset of held streams": 0,
      "row after a reset in one batch": 0,
      "reset inside a snapshot": 0,
      "snapshot-end that drops a stream": 0,
      "snapshot-end that keeps a stream": 0,
      "snapshot-end with no snapshot": 0,
      "row after a snapshot-end in one batch": 0,
      "delete inside a snapshot": 0,
      "open snapshot at a batch end": 0,
    };

    const result = yield* Arbitrary.checkEffect(
      Arbitrary.all(inputs),
      ({ history: { saved, batches } }) => {
        const model: Model = { cursors: new Map(saved), open: undefined };

        for (const batch of batches) {
          const removed = new Set<string>();
          let reset = false;
          let ended = false;

          for (const event of batch) {
            const held = new Map(model.cursors);

            if (DurableState.isControl(event)) {
              const control = event.headers.control;

              if (control === "reset") {
                reset = true;

                if (held.size > 0) seen["reset of held streams"] += 1;

                if (model.open !== undefined) seen["reset inside a snapshot"] += 1;
              } else if (control === "snapshot-end") {
                if (model.open === undefined) seen["snapshot-end with no snapshot"] += 1;
                else {
                  ended = true;

                  for (const stream of held.keys())
                    seen[
                      model.open.has(stream)
                        ? "snapshot-end that keeps a stream"
                        : "snapshot-end that drops a stream"
                    ] += 1;
                }
              }
            } else if (DurableState.isUpsert(event)) {
              const { offset, closed } = event.value;
              const prior = held.get(event.key);

              if (removed.has(event.key)) seen["reuse of a removed stream in one batch"] += 1;

              if (reset) seen["row after a reset in one batch"] += 1;

              if (ended) seen["row after a snapshot-end in one batch"] += 1;

              if (offset === "-1") seen["row with no position"] += 1;
              else if (prior !== undefined && offset > prior.offset)
                seen["row past a saved cursor"] += 1;
              else if (prior !== undefined && offset < prior.offset)
                seen["row behind a saved cursor"] += 1;
              else if (prior?.closed === false && closed === true)
                seen["close that does not move"] += 1;
            } else {
              removed.add(event.key);

              if (held.has(event.key)) seen["delete of a held stream"] += 1;

              if (model.open?.has(event.key) === true) seen["delete inside a snapshot"] += 1;
            }

            applyEvent(model, event);
          }

          if (model.open !== undefined) seen["open snapshot at a batch end"] += 1;
        }

        return true;
      },
      checks,
    );

    expect(result._tag).toBe("Passed");
    expect(Record.filter(seen, (count) => count < 10)).toEqual({});
  }),
);
