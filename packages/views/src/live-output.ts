import { compare, ZERO_OFFSET, type Offset } from "@streamsy/core";
import { Array, Effect, PubSub, Record, Stream, type Exit, type Take } from "effect";
import type { CircuitError } from "./circuit.ts";
import type { LiveSnapshot, Views } from "./live.ts";
import { deepFreeze } from "./relation.ts";
import { groupEdits, OutputRelation } from "./output-relation.ts";
import { encodeRowKey } from "./runtime/key.ts";
import type { OutputChange } from "./sql/engine.ts";

type Tails = Readonly<Record<string, { readonly offset: Offset }>>;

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

    let offsets: Readonly<Record<string, Offset>> = Object.freeze(
      Record.fromEntries(Array.map(inputs, (key) => [key, ZERO_OFFSET] as const)),
    );

    let tails: Tails | undefined;
    let caughtUp = false;
    let current: LiveSnapshot<V> | undefined;

    const reachTails = () =>
      tails !== undefined &&
      Record.every(tails, (tail, key) => compare(offsets[key] ?? ZERO_OFFSET, tail.offset) >= 0);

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
      stage: (changes: readonly OutputChange[], next: Record<string, Offset>) => {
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
      captureTails: (target: Tails) =>
        Effect.sync(() => {
          tails = target;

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
