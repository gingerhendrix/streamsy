/* oxlint-disable typescript/no-explicit-any -- `any` in the binding constraint and in `infer` positions accepts every circuit binding. */
import { Array, Effect, Option, Order, Predicate, Record } from "effect";
import { DurableState, type ReadFailure, type StreamNotFound, type Streamsy } from "@streamsy/core";
import { Streams, StreamsReader } from "@streamsy/core/protocol";
import { Projection, type ProjectionFault } from "@streamsy/projection";
import { PlanCheckFailed } from "./check.ts";
import {
  savedOutputsOf,
  type CircuitBinding,
  type OutputMap,
  type SavedOutput,
  type ViewMap,
} from "./circuit.ts";
import type { RowOf } from "./relation.ts";
import { asRowKey, compareRowKeys, encodeRowKey } from "./runtime/key.ts";

/** Any circuit binding: `declaration.at(params)` or `declaration.singleton`. */
type AnyCircuitBinding = CircuitBinding<any, any, any, boolean>;

/** The rows of each view of one output, typed as `LiveSnapshot.rows` types them. */
type ViewRows<V> = { readonly [K in keyof V]: ReadonlyArray<RowOf<V[K]>> };

/** `true` when the output is `Projection.perGeneration(..., { routeBy })`. */
type IsRouted<O> =
  O extends Projection.PerGeneration<any, string, infer By>
    ? [By] extends [never]
      ? false
      : true
    : false;

/**
 * The `rows` of `View.saved`. A `View.circuit` binding gives the rows of each view. A
 * `View.circuitOutputs` binding gives them under each output name, without its routed outputs.
 */
export type SavedRows<B> =
  B extends CircuitBinding<infer V extends ViewMap, infer O extends OutputMap, any, infer Single>
    ? Single extends true
      ? ViewRows<V["output"]>
      : {
          readonly [K in keyof O as IsRouted<O[K]> extends true ? never : K]: K extends keyof V
            ? ViewRows<V[K]>
            : never;
        }
    : never;

/** What `View.saved` returns: the rows the circuit last committed to its output States. */
export interface Saved<Rows> {
  readonly rows: Rows;
}

/** The faults of `View.saved`: the checkpoint read's and the output streams' read faults. */
export type SavedError = ProjectionFault | ReadFailure;

type StreamServices<B> = B extends {
  readonly streams: Readonly<Record<string, Streamsy.Address<unknown, infer R>>>;
}
  ? R
  : never;

/** The services of `View.saved`: the write path's, to read the checkpoint, and the outputs'. */
export type SavedServices<B extends AnyCircuitBinding> =
  | Effect.Services<ReturnType<typeof Projection.saved<B>>>
  | StreamServices<B>;

/** A message type in place of the binding when its one output is routed. */
type NotRouted<B> =
  B extends CircuitBinding<any, infer O extends OutputMap, any, true>
    ? IsRouted<O["output"]> extends true
      ? {
          readonly "View.saved does not read a routed output. Read each route's stream": true;
        }
      : unknown
    : unknown;

type Row = Readonly<Record<string, unknown>>;

/**
 * The encoded row key of a row: its collection key fields, as the engine encodes the keys that
 * order `View.live` rows. A key that is not a scalar or tuple of scalars falls back to the
 * State key, which is a string.
 */
const sortKey = (row: Row, key: SavedOutput["views"][number]["key"], stateKey: string) => {
  const fields = [key].flat();
  const value = fields.length === 1 ? row[fields[0]!] : Array.map(fields, (field) => row[field]);

  try {
    // SAFETY: asRowKey validates the value at run time and throws for any other value.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- asRowKey checks the JSON value.
    return encodeRowKey(asRowKey(value as Parameters<typeof asRowKey>[0]));
  } catch {
    return encodeRowKey(stateKey);
  }
};

const byRowKey = Order.make<{ readonly sort: string }>((left, right) => {
  const order = compareRowKeys(left.sort, right.sort);

  return order < 0 ? -1 : order > 0 ? 1 : 0;
});

const routedRead = (output: string) =>
  Effect.die(
    new PlanCheckFailed({
      issues: [
        {
          code: "routed-output-read",
          output,
          path: "output",
          message: "View.saved cannot read a routed output. Read each route's stream",
        },
      ],
    }),
  );

const isStreamNotFound = (error: ReadFailure): error is StreamNotFound =>
  Predicate.isTagged(error, "StreamNotFound");

/** Collect one output stream and fold it into its views' rows, each in row-key order. */
const readOutput = Effect.fnUntraced(function* <R>(
  address: Streamsy.Address<unknown, R>,
  output: SavedOutput,
  started: boolean,
) {
  const empty = Record.fromEntries(Array.map(output.views, ({ name }) => [name, []] as const));

  if (!("collections" in address) || !Predicate.isObject(address.collections))
    return yield* Effect.die(new TypeError(`Circuit output ${address.id} is not a State stream`));

  const { wire } = yield* address.stream;

  const collected = yield* Streams.collect(address).pipe(
    Effect.provideService(StreamsReader, wire),
    Effect.map(({ items }) => Option.some(items)),
    // The first unit creates the output. Before it, the output has no rows.
    Effect.catchIf(
      (error) => !started && isStreamNotFound(error),
      () => Effect.succeedNone,
    ),
  );

  if (Option.isNone(collected)) return empty;

  const source = {
    // SAFETY: a circuit output is a State address, so its collections are the State's.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Checked to be an object above; the State declaration typed it.
    collections: address.collections as DurableState.Collections,
  };

  const { rows } = DurableState.materialize(
    DurableState.materialized(source),
    // SAFETY: the output address's codec decodes each item as an event of its collections.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- See SAFETY above.
    collected.value as ReadonlyArray<DurableState.CollectionsEvent<DurableState.Collections>>,
  );

  return Record.fromEntries(
    Array.map(output.views, ({ name, key }) => {
      const entries = Array.map([...(rows[name]?.entries() ?? [])], ([stateKey, value]) => ({
        // SAFETY: a decoded State row is an object with string field names.
        // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- See SAFETY above.
        sort: Predicate.isObject(value) ? sortKey(value as Row, key, stateKey) : stateKey,
        value,
      }));

      return [name, Array.map(Array.sort(entries, byRowKey), ({ value }) => value)] as const;
    }),
  );
});

/**
 * What `savedRows` reads from a circuit binding. The output services are erased here, and
 * `saved` restores them from the binding's type.
 */
type SavedBinding = Pick<
  CircuitBinding<ViewMap, OutputMap>,
  "id" | "generation" | "params" | "inputs" | "state" | "writePath"
> & { readonly streams: Readonly<Record<string, Streamsy.Address<unknown, never>>> };

const savedRows = Effect.fn("View.saved")(function* (bound: SavedBinding) {
  const circuit = savedOutputsOf(bound);

  if (circuit === undefined)
    return yield* Effect.die(new TypeError("View.saved requires a View.circuit binding"));

  if (circuit.single && circuit.outputs["output"]?.routed === true)
    return yield* routedRead("output");

  // The checkpoint read fails for a retired generation, and tells a missing output before the
  // first unit from an output that was removed after it.
  const { offsets } = yield* Projection.saved(bound);
  const started = Array.some(Record.values(offsets), (offset) => offset !== "-1");
  const result: Record<string, unknown> = {};

  for (const [name, output] of Record.toEntries(circuit.outputs)) {
    if (output.routed) continue;
    const address = bound.streams[name];

    if (address === undefined)
      return yield* Effect.die(new TypeError(`Circuit binding has no output stream ${name}`));

    result[name] = yield* readOutput(address, output, started);
  }

  return { rows: circuit.single ? result["output"] : result };
});

/**
 * Returns the rows a circuit last committed to its output States. It reads the output streams
 * and does not run the circuit. The binding carries the generation, so a raised generation
 * reads the new generation's outputs.
 *
 * Each view's rows are in the order `View.live` uses: by the output collection's key, in encoded
 * row-key order. A `View.circuit` binding gives `{ rows: { [view]: Row[] } }`. A
 * `View.circuitOutputs` binding gives `{ rows: { [output]: { [view]: Row[] } } }`, without its
 * routed outputs. A `View.circuit` with a routed output does not type-check, and dies with
 * `PlanCheckFailed` (`code: "routed-output-read"`).
 *
 * Before the first unit, every view has no rows. `Projection.forget` keeps the output streams,
 * so after it `View.saved` still returns the rows they hold.
 *
 * The result has no input offsets: a unit can commit between the checkpoint read and the output
 * reads, so they would not always match the rows. Use `Projection.saved` for the offsets. With
 * several outputs, each output is read on its own, so one output can include a unit that an
 * output read before it does not.
 *
 * Fails with `ProjectionFault` when the checkpoint cannot be read, for example
 * `RetiredGeneration` after `Projection.retire`, and with the output streams' read faults.
 */
export const saved: <B extends AnyCircuitBinding>(
  bound: B & NotRouted<B>,
) => Effect.Effect<Saved<SavedRows<B>>, SavedError, SavedServices<B>> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: savedRows builds the rows of each output that the declaration lists, by the view names that SavedRows reads from the same declaration. TS cannot relate the runtime outputs to B.
  savedRows as never;
