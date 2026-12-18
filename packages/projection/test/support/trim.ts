/**
 * What a trim and a custom compact promise to readers and projections, as one scenario for every
 * host. It throws on a broken promise in place of `expect`, because it also runs inside workerd.
 */
import { Array, Effect, Layer, Option, Schema, Stream } from "effect";
import { Offset, type StorageOwner, Streamsy } from "@streamsy/core";
import { Protocol, type StreamsReader, type StreamsWriter } from "@streamsy/core/protocol";
import { type CheckpointStore, Projection } from "@streamsy/projection";

const Fact = Schema.Struct({ n: Schema.Finite });

export class Facts extends Streamsy.json<Facts>()("Trim/Facts", "facts/:id", {
  params: { id: Schema.String },
  schema: Fact,
}) {}

/** The stream of facts over a host's protocol layer. */
export const withFacts = <E, R>(
  local: Layer.Layer<StorageOwner | CheckpointStore | StreamsReader | StreamsWriter, E, R>,
) => Protocol.bind(local, Streamsy.group(Facts)).pipe(Layer.provideMerge(local));

const check = <A>(what: string, actual: A, expected: NoInfer<A>) => {
  const [left, right] = [JSON.stringify(actual), JSON.stringify(expected)];

  if (left !== right) throw new Error(`${what}: expected ${right}, got ${left}`);
};

const random = (seed: number) => {
  let state = seed;

  return (below: number) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;

    return Math.floor((state / 0x1_0000_0000) * below);
  };
};

/**
 * The total of the numbers, as of the last start. The binding reads from `"-1"` again after a
 * trim, so the fold drops what it counted before.
 */
const totalOf = (id: string) =>
  Projection.fold({
    id: `trim-total-${id}`,
    inputs: { facts: Facts.address({ id }) },
    onOffsetGone: { facts: "restart" },
    state: { schema: Schema.Finite, initial: 0 },
    fold: (total, { index, item }, unit) =>
      (index === 0 && unit.ranges.facts?.from === "-1" ? 0 : total) + item.n,
  }).singleton;

interface Reader {
  cursor: Offset | "-1";
  total: number;
  seen: Array<number>;
}

const fresh = (): Reader => ({ cursor: "-1", total: 0, seen: [] });

const sum = (messages: Stream.Stream<Streamsy.Stored<typeof Fact.Type>>) =>
  Stream.fromEffect(
    Stream.runFold(
      messages,
      () => 0,
      (total, { item }) => total + item.n,
    ).pipe(Effect.map((n) => ({ item: { n } }))),
  );

/**
 * Random trims and custom compacts between appends. A reader that starts again on `OffsetGone`
 * ends with what a full read gives: the whole sum for a summary, and for the others each number
 * at most once and every number that is left. The host's `readLimit` must be small, so that
 * readers stop inside a head.
 */
export const readersRestart = Effect.fn("Test.readersRestart")(function* (rounds: number) {
  const facts = yield* Facts;
  const next = random(11);
  const stats = { restarts: 0, insideHead: 0, trims: 0, summaries: 0, filters: 0 };

  for (let round = 0; round < rounds; round++) {
    const kind = (["trim", "summary", "filter"] as const)[round % 3] ?? "trim";
    const id = `model-${round}`;
    const stream = facts.at({ id });
    const total = totalOf(id);
    const readers: Array<Reader> = [];
    let size = 0;
    yield* stream.create();

    /** Read one page. Returns whether the reader is at the tail. */
    const page = (reader: Reader) =>
      stream.wire.read(Facts.address({ id }).id, { offset: reader.cursor }).pipe(
        Effect.map((result) => {
          for (const { data } of result.messages) {
            const { n } = Schema.decodeUnknownSync(Fact)(
              JSON.parse(new TextDecoder().decode(data)),
            );

            reader.total += n;
            reader.seen.push(n);
          }

          reader.cursor = result.nextOffset;

          if (!reader.cursor.endsWith("_0000000000000000")) stats.insideHead++;

          return result.upToDate;
        }),
        Effect.catchTag("OffsetGone", () =>
          Effect.sync(() => {
            Object.assign(reader, fresh());
            stats.restarts++;

            return false;
          }),
        ),
      );

    for (let step = 0; step < 4; step++) {
      const offsets: Array<Offset> = [];

      for (let left = next(10) + 1; left > 0; left--)
        offsets.push((yield* stream.append([{ n: ++size }])).offset);
      readers.push(fresh());

      for (const reader of readers) for (let k = next(4); k > 0; k--) yield* page(reader);

      if (next(2) === 1) yield* Projection.run(total, { limit: 1 });
      const through = offsets[next(offsets.length)]!;

      if (kind === "trim") {
        yield* stream.trim({ through });
        stats.trims++;
      } else if (kind === "summary") {
        yield* stream.compact({ through, replace: sum });
        stats.summaries++;
      } else {
        yield* stream.compact({ through, replace: Stream.filter(({ item }) => item.n % 2 === 0) });
        stats.filters++;
      }

      check(`${id} repeat`, yield* stream.trim({ through }), { removed: 0 });

      for (const reader of readers) if (next(2) === 1) yield* page(reader);
    }

    const full = fresh();

    while (!(yield* page(full)));
    const all = (size * (size + 1)) / 2;

    if (kind === "summary") {
      check(`${id} total`, full.total, all);
      check(`${id} projection`, (yield* Projection.current(total)).state, all);
      check(`${id} projection`, (yield* Projection.run(total)).state, all);
    }

    for (const reader of readers) {
      while (!(yield* page(reader)));

      if (kind === "summary") check(`${id} reader`, reader.total, all);
      else {
        check(`${id} repeated`, new Set(reader.seen).size, reader.seen.length);
        check(`${id} lost`, Array.difference(full.seen, reader.seen), []);
      }
    }
  }

  return stats;
});

/** A replace that commits during the plan, even with one message at the same offset, plans again. */
export const plansSeeTheTrimPoint = Effect.gen(function* () {
  const stream = (yield* Facts).at({ id: "plans" });
  yield* stream.create();
  const offsets: Array<Offset> = [];

  for (const n of [1, 2, 3]) offsets.push((yield* stream.append([{ n }])).offset);
  let runs = 0;

  const removed = yield* stream.compact({
    through: offsets[2]!,
    replace: (messages) =>
      Stream.unwrap(
        Effect.gen(function* () {
          const all = yield* Stream.runCollect(messages);

          if (++runs === 1)
            yield* stream.compact({
              through: offsets[0]!,
              replace: () => Stream.make({ item: { n: 100 } }),
            });

          return sum(Stream.fromIterable(all));
        }),
      ),
  });

  check("runs", runs, 2);
  check("removed", removed, { removed: 3 });
  check("items", (yield* stream.collect()).items, [{ n: 105 }]);
});

/**
 * A pin from the start, whose one message a custom compact replaced at the same offset. A read
 * from "-1" never fails, so only the trim point in the pin shows the replace.
 */
export const pinsSeeTheTrimPoint = Effect.gen(function* () {
  for (const [name, replaced] of [
    ["kept", false],
    ["replaced", true],
  ] as const) {
    const stream = (yield* Facts).at({ id: `pin-${name}` });
    yield* stream.create();
    yield* stream.append([{ n: 1 }]);
    const { offset: first } = yield* stream.append([{ n: 2 }]);
    // The pin holds this trim point. It must not fail a retry on its own.
    yield* stream.compact({ through: first, replace: sum });
    let fail = true;
    const seen: Array<ReadonlyArray<number>> = [];
    const keys: Array<string> = [];

    const projection = Projection.process({
      id: `trim-pin-${name}`,
      inputs: { facts: Facts.address({ id: `pin-${name}` }) },
      process: (batch, unit) =>
        Effect.suspend(() => {
          seen.push(Array.map(batch.facts.items, ({ n }) => n));
          keys.push(`${unit.idempotencyKey} ${"horizon" in (unit.ranges.facts ?? {})}`);

          return fail ? Effect.fail("crash" as const) : Effect.void;
        }),
    }).singleton;

    check(`${name} first run`, (yield* Effect.result(Projection.run(projection)))._tag, "Failure");
    fail = false;

    if (replaced) {
      // A trim point at or above the first message of the pin, and the same first offset.
      const { offset } = yield* stream.append([{ n: 4 }]);
      yield* stream.compact({
        through: offset,
        replace: () => Stream.make({ item: { n: 50 } }),
      });
    } else yield* stream.append([{ n: 4 }]);

    const retried = yield* Effect.result(Projection.run(projection));

    if (replaced)
      check(
        "replaced range",
        retried._tag === "Failure" && retried.failure !== "crash"
          ? retried.failure.reason._tag
          : "none",
        "RangeUnreproducible",
      );
    else {
      check("retried", seen, [[3], [3], [4]]);
      check("retried unit", keys[1], keys[0]);
    }
  }

  // The same offsets on both sides: one message at `H`, replaced by one message at `H`.
  const stream = (yield* Facts).at({ id: "pin-same" });
  yield* stream.create();
  const { offset } = yield* stream.append([{ n: 1 }]);
  let fail = true;

  const projection = Projection.process({
    id: "trim-pin-same",
    inputs: { facts: Facts.address({ id: "pin-same" }) },
    process: () => Effect.suspend(() => (fail ? Effect.fail("crash" as const) : Effect.void)),
  }).singleton;

  check("same first run", (yield* Effect.result(Projection.run(projection)))._tag, "Failure");
  fail = false;
  yield* stream.compact({ through: offset, replace: () => Stream.make({ item: { n: 9 } }) });
  const retried = yield* Effect.result(Projection.run(projection));
  check(
    "same offsets",
    retried._tag === "Failure" && retried.failure !== "crash"
      ? retried.failure.reason._tag
      : "none",
    "RangeUnreproducible",
  );
});

const DayStarts = Schema.Struct({
  last: Schema.NullOr(Offset),
  days: Schema.Array(Schema.Struct({ day: Schema.Finite, before: Schema.NullOr(Offset) })),
});

/** The fold that finds where a day begins, with a late message for an old day. */
export const trimsByDay = Effect.gen(function* () {
  const stream = (yield* Facts).at({ id: "days" });
  yield* stream.create();

  const days = Projection.fold({
    id: "trim-days",
    inputs: { facts: Facts.address({ id: "days" }) },
    transaction: true,
    state: { schema: DayStarts, initial: { last: null, days: [] } },
    // `n` is the day, and its fraction the time of the day.
    fold: (state, { item, offset }) => {
      if (offset === undefined) return state;
      const day = Math.floor(item.n);
      const newest = state.days.at(-1)?.day ?? 0;

      return {
        last: offset,
        days: day > newest ? [...state.days, { day, before: state.last }] : state.days,
      };
    },
  }).singleton;

  const job = (firstDayToKeep: number) =>
    Effect.gen(function* () {
      yield* Projection.run(days);
      const { state } = yield* Projection.current(days);
      const first = Array.findFirst(state.days, ({ day }) => day >= firstDayToKeep);
      const through = Option.getOrUndefined(first)?.before;

      return through === undefined || through === null
        ? undefined
        : yield* stream.trim({ through });
    });

  // Day 1, day 2, a late message for day 1, day 2 again, day 3, and a late one for day 2.
  for (const n of [1.1, 1.2, 2.1, 1.9, 2.2, 3.1, 2.9]) yield* stream.append([{ n }]);
  check("nothing so new", yield* job(4), undefined);
  check("before day 2", yield* job(2), { removed: 2 });
  // The late message of day 1 stays, because it is above the cut. No message of day 2 is lost.
  check(
    "left",
    Array.map((yield* stream.collect()).items, ({ n }) => n),
    [2.1, 1.9, 2.2, 3.1, 2.9],
  );
  check("the same day again", yield* job(2), { removed: 0 });
  yield* stream.append([{ n: 4.1 }]);
  check("before day 4", yield* job(4), { removed: 5 });
  check("the fold goes on", (yield* Projection.run(days)).status, "caught-up");
});

/** Every promise in this file, with the counts of the random part. */
export const trimScenario = (rounds: number) =>
  Effect.gen(function* () {
    yield* plansSeeTheTrimPoint;
    yield* pinsSeeTheTrimPoint;
    yield* trimsByDay;

    return yield* readersRestart(rounds);
  });
