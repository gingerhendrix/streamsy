import { compare, type Offset, type Streamsy } from "@streamsy/core";
import type { InputOffset } from "@streamsy/projection";
import { Array, Effect, PubSub, Record, Stream, type Exit, type Take } from "effect";
import type { CircuitError } from "./circuit.ts";
import type { LiveSnapshot, Views } from "./live.ts";
import { deepFreeze } from "./relation.ts";
import { groupEdits, OutputRelation } from "./output-relation.ts";
import { encodeRowKey } from "./runtime/key.ts";
import type { OutputChange } from "./sql/engine.ts";

type Tails = Readonly<Record<string, { readonly offset: Offset }>>;

/**
 * The inputs that no unit has read and that hold nothing up to their captured tail. Offsets are
 * opaque, so `"-1"` compares with no tail. One read from the start answers instead. A failed
 * read leaves the input out: the follower reports the fault, and its first unit catches up.
 */
export const emptyInputs = <R>(
  inputs: Readonly<Record<string, Streamsy.Address<unknown, R>>>,
  target: Tails,
  offsets: Readonly<Record<string, InputOffset>>,
): Effect.Effect<ReadonlySet<string>, never, R> =>
  Effect.forEach(
    Record.toEntries(target),
    ([key, tail]) => {
      const address = inputs[key];

      if (address === undefined || (offsets[key] ?? "-1") !== "-1") return Effect.succeed([]);

      return Effect.gen(function* () {
        const { wire } = yield* address.stream;
        const page = yield* wire.read(address.id, { offset: "-1" });

        return page.messages.length === 0 && compare(page.nextOffset, tail.offset) >= 0
          ? [key]
          : [];
      }).pipe(Effect.orElseSucceed(() => []));
    },
    { concurrency: "unbounded" },
  ).pipe(Effect.map((keys) => new Set(keys.flat())));

export const makeLiveOutputs = <V extends Views>(
  names: readonly string[],
  inputs: readonly string[],
) =>
  Effect.gen(function* () {
    // Reserve room for a wake and the terminal exit, including for late subscribers.
    const signals = yield* PubSub.sliding<Take.Take<void, CircuitError>>({
      capacity: 2,
      replay: 2,
    });

    const relations = Record.fromEntries(
      Array.map(names, (name) => [name, new OutputRelation()] as const),
    );

    let offsets: Readonly<Record<string, InputOffset>> = Object.freeze(
      Record.fromEntries(Array.map(inputs, (key) => [key, "-1"] as const)),
    );

    let tails: Tails | undefined;
    let emptyAtStart: ReadonlySet<string> = new Set();
    let caughtUp = false;
    let current: LiveSnapshot<V> | undefined;

    const reachTails = () =>
      tails !== undefined &&
      Record.every(tails, (tail, key) => {
        const offset = offsets[key] ?? "-1";

        // "-1" compares with no offset. An unread input is caught up only when it is empty.
        return offset === "-1" ? emptyAtStart.has(key) : compare(offset, tail.offset) >= 0;
      });

    const signal = () => {
      current = undefined;

      // publishUnsafe drops the wake when one subscriber holds a full buffer. This slides
      // instead, and a sliding publish never suspends, so it can run in the commit callback.
      // oxlint-disable-next-line effecttsgo/run-effect-inside-effect -- The commit callback is synchronous, and the publish needs no services.
      Effect.runSync(PubSub.publish(signals, [undefined]));
    };

    const read = () =>
      (current ??= Object.freeze({
        // SAFETY: Each output contains the rows of the relation compiled from its declaration.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The engine represents rows as JSON.
        rows: Object.freeze(
          Record.map(relations, (relation) => relation.frozenArray),
        ) as LiveSnapshot<V>["rows"],
        offsets,
        caughtUp,
      }));

    signal();

    return {
      stage: (changes: readonly OutputChange[], next: Record<string, InputOffset>) => {
        const staged = groupEdits(
          Array.map(changes, (change) => ({
            relation: relations[change.view]!,
            key: encodeRowKey(change.key),
            row: change.kind === "delete" ? undefined : deepFreeze(structuredClone(change.value)),
          })),
        );

        return () => {
          for (const [relation, edits] of staged) relation.update(edits);

          offsets = Object.freeze(next);
          caughtUp ||= reachTails();
          signal();
        };
      },
      offsets: () => offsets,
      /** `empty` names the inputs that no unit has read and that hold nothing up to the tail. */
      captureTails: (target: Tails, empty: ReadonlySet<string> = new Set()) =>
        Effect.sync(() => {
          tails = target;
          emptyAtStart = empty;

          if (reachTails()) {
            caughtUp = true;
            signal();
          }
        }),
      end: (exit: Exit.Exit<void, CircuitError>) => PubSub.publish(signals, exit),
      snapshot: Effect.sync(read),
      snapshots: Stream.fromPubSubTake(signals).pipe(
        Stream.map(read),
        Stream.changesWith(Object.is),
      ),
    };
  });
