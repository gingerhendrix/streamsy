import {
  frontierOutputs,
  frontierResult,
  frontierStreamResult,
  unitFrontiers,
} from "./frontier.ts";
/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord and Range are Schema.Struct plain data records. */
import { Array, Clock, Effect, Option, Record } from "effect";
import {
  inputEntries,
  emptySlice,
  type InputServices,
  type InputMap,
  type Slice,
  type Slices,
} from "./batch.ts";
import { advance, rangesOf, restore } from "./checkpoint-store.ts";
import { HandlerFailed, type Pending } from "./commit.ts";
import {
  isPinned,
  setDetails,
  withState as settled,
  type Details,
  type Result as Settled,
} from "./commit/internal.ts";
import { forget } from "./forget.ts";
import { ProjectionFault, InvalidRecord } from "./fault.ts";
import type { Executable } from "./executable.ts";
import { readInputs, reproduce, validateOptions, type RunOptions } from "./read.ts";
import {
  offsetsOf,
  stateOf,
  type Decodable,
  type Offsets,
  type Snapshot,
  type StateValue,
} from "./snapshot.ts";
import { unitOf, type Unit } from "./unit.ts";
import { boundOutputs } from "./outputs.ts";
import { GenerationOutputs } from "./per-generation.ts";

/** The result of one `pass`: one committed unit (`progress`), or no input or wake to commit. */
export interface PassResult<Inputs extends InputMap = InputMap> {
  readonly status: "progress" | "caught-up" | "source-closed";
  readonly units: number;
  readonly items: number;
  readonly offsets: Offsets<Inputs>;
}

/** One runner cycle: the committed state and offsets, plus the work that the cycle did. */
export interface Progress<S, Inputs extends InputMap = InputMap> extends Snapshot<S, Inputs> {
  readonly status: "caught-up" | "limit-reached" | "source-closed";
  /** Next recorded process wake, in epoch milliseconds. */
  readonly wakeAt: Option.Option<number>;
  /** Units that this cycle committed. */
  readonly units: number;
  /** Input items in those units. */
  readonly items: number;
}

/** Internal: a pass result plus the encoded state of the record that the pass left. */
interface Step<Inputs extends InputMap = InputMap> extends PassResult<Inputs> {
  readonly encoded: string | undefined;
  readonly wakeAt: Option.Option<number>;
  readonly dueOnly?: boolean;
}

/**
 * Internal: a cycle before its state is decoded. The offsets and the encoded state come
 * from the last pass, so they always match.
 */
export type Cycle<Inputs extends InputMap = InputMap> = Omit<Progress<unknown, Inputs>, "state"> & {
  readonly encoded: string | undefined;
};

/** Internal run metadata, never exposed as Projection.run options. */
export interface RunContext {
  readonly attempt: number;
  readonly unit: (unit: Unit | undefined) => void;
}

/**
 * Internal: one pass that also returns the encoded state it committed, or the stored
 * state when it found no input.
 */
const step = Effect.fn("Projection.pass")(function* <
  Inputs extends InputMap,
  E,
  R,
  Q,
  Result,
  P,
  OR = never,
>(
  projection: Executable<Inputs, E, R, Q, Result, P, unknown, OR>,
  context?: RunContext,
  allowEmptyDue = true,
): Effect.fn.Return<
  Step<Inputs>,
  E | ProjectionFault,
  Exclude<R, P> | Q | OR | InputServices<Inputs>
> {
  context?.unit(undefined);
  const before = yield* restore(projection, projection.commit);

  if (before.record.ended) {
    yield* forget(projection);

    // The last unit already committed this state. Report it with its own offsets.
    return {
      status: "source-closed",
      units: 0,
      items: 0,
      offsets: offsetsOf<Inputs>(before.record),
      encoded: before.record.state,
      wakeAt: Option.fromUndefinedOr(before.record.wakeAt),
    };
  }

  const pending = before.record.pending;

  if (pending !== undefined && !isPinned(projection.commit))
    return yield* new ProjectionFault({
      phase: "load",
      reason: new InvalidRecord({
        message: `Commit ${projection.commit.name} cannot resume a pinned unit`,
      }),
    });
  let batch: Slices<Inputs>;
  let counts: Record<string, number>;
  let count = 0;
  let due = pending?.due;
  let dueOnly = pending !== undefined && due !== undefined && Record.isEmptyRecord(pending.ranges);

  if (pending === undefined && before.record.wakeAt !== undefined) {
    const now = yield* Clock.currentTimeMillis;

    if (before.record.wakeAt <= now) due = before.record.wakeAt;
  }

  if (pending !== undefined) {
    counts = Record.map(pending.ranges, (range) => range.count);
    const slices: Record<string, Slice<unknown>> = {};

    for (const [name, address] of inputEntries(projection.inputs)) {
      const range = pending.ranges[name];

      if (range === undefined) slices[name] = emptySlice(before.record.inputs[name] ?? "");
      else {
        const read = yield* reproduce(name, address, range);
        slices[name] = read.slice;
        count += read.slice.items.length;
      }
    }

    // SAFETY: each slice is reproduced with its declared input codec.
    // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Each slice is reproduced through its declared codec; TS cannot infer the mapped keys from a string record.
    batch = slices as Slices<Inputs>;
  } else {
    const read = yield* readInputs(
      projection.inputs,
      before.record.inputs,
      Option.isSome(before.loaded.record),
    );

    batch = read.slices;
    count = read.items;
    counts = read.counts;

    const terminal = Array.some(
      Record.toEntries<string, Slice<unknown>>(batch),
      ([name, slice]) =>
        slice.gone === true || (slice.closed && slice.upToDate && !before.record.closed?.[name]),
    );

    const empty = Record.isEmptyRecord(counts);

    if (empty && !terminal && (due === undefined || !allowEmptyDue))
      return {
        status: Array.every(Record.values<string, Slice<unknown>>(batch), (slice) => slice.closed)
          ? "source-closed"
          : "caught-up",
        units: 0,
        items: 0,
        offsets: offsetsOf<Inputs>(before.record),
        encoded: before.record.state,
        wakeAt: Option.fromUndefinedOr(before.record.wakeAt),
      };

    dueOnly = empty && !terminal;

    if (dueOnly) {
      // Closed inputs have already contributed their terminal ranges. A wake alone
      // carries empty slices and no ranges, even when all inputs are closed.
      // SAFETY: every declared key is retained, and an empty slice fits every item codec.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Record.map erases mapped input keys while retaining every slice.
      batch = Record.map(batch, (_slice, name) =>
        emptySlice(before.record.inputs[name] ?? ""),
      ) as Slices<Inputs>;
    }
  }

  const gone = Array.some(
    Record.values<string, Slice<unknown>>(batch),
    (slice) => slice.gone === true,
  );

  const ranges = pending?.ranges ?? (dueOnly ? {} : rangesOf(batch));

  const unit = unitOf(projection.id, projection.generation, projection.params, ranges, due);

  context?.unit(unit);

  const { pending: _pending, wakeAt: _wakeAt, ...record } = before.record;
  const closed = { ...record.closed };

  for (const [name, slice] of Record.toEntries<string, Slice<unknown>>(batch)) {
    if (slice.closed && slice.upToDate) closed[name] = true;
  }

  const next = {
    ...record,
    inputs: advance(record.inputs, ranges),
    closed,
  };

  if (gone) Object.assign(next, { ended: true });
  const outputs: Record<string, Details["outputs"][string]> = {};
  let generationOutputs: Map<string, Details["outputs"][string]> | undefined;

  for (const [name, address] of Record.toEntries(boundOutputs(projection))) {
    const service = yield* address.stream;
    const generation = projection[GenerationOutputs]?.get(name);
    const output = { address, service, generation };

    outputs[name] = output;

    if (generation !== undefined) (generationOutputs ??= new Map()).set(name, output);
  }

  let prepared: unknown;
  // The last result of `run`. The Commit stores the state of the run that it commits.
  let result: Result | undefined;

  const processed = Effect.suspend(() =>
    projection.process(batch, unit, before.record.state, prepared, context?.attempt ?? 1),
  ).pipe(
    Effect.map((value) => {
      const frontier = frontierOutputs(projection);

      if (projection.accepted === undefined && frontier === undefined) return value;

      // SAFETY: build validates an output-writing Commit before installing kernel outputs.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The kernel adds outputs while retaining the handler's encoded state.
      const handled = value as Settled;

      // One set of rows for either destination: `frontier: true` or a frontier stream.
      const rows = unitFrontiers(projection.inputs, unit, batch, before.record.closed);

      const withFrontier =
        frontier === undefined ? handled : frontierResult(handled, frontier, rows);

      const enriched =
        projection.accepted === undefined
          ? withFrontier
          : frontierStreamResult(withFrontier, projection.accepted, rows);

      // SAFETY: only the two built-in output Commit strategies consume this enriched result.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The encoded state and original output batches are retained by the adapter.
      return enriched as Result;
    }),
    Effect.tap((value) =>
      Effect.sync(() => {
        result = value;
      }),
    ),
    Effect.mapError((error) => new HandlerFailed({ error })),
  );

  // SAFETY: the runner requires Exclude<R, P> from its caller; apply supplies P in the same Effect context.
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion, typescript/no-unsafe-type-assertion -- TypeScript cannot prove that apply supplies P for Exclude<R, P>; see SAFETY.
  const run = processed as Effect.Effect<Result, HandlerFailed, P>;

  const preparing =
    projection.prepare === undefined
      ? undefined
      : Effect.suspend(() => projection.prepare!(batch, unit)).pipe(
          Effect.tap((value) =>
            Effect.sync(() => {
              prepared = value;
            }),
          ),
          Effect.asVoid,
          Effect.mapError((error) => new HandlerFailed({ error })),
        );

  // SAFETY: Q includes prepare requirements and the runner requires Q from its caller.
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion, typescript/no-unsafe-type-assertion -- The runner's caller supplies the prepare requirements in Q; see SAFETY.
  const prepare = preparing as Effect.Effect<void, HandlerFailed> | undefined;

  const request: Pending<Result, P> = setDetails(
    { key: projection, unit, loaded: before.loaded, next, run },
    {
      outputs,
      prepare,
      ranges: Record.fromEntries(
        Array.map(Record.toEntries(ranges), ([name, range]) => [
          name,
          {
            ...range,
            count: counts[name] ?? 0,
            closed: batch[name]?.closed ?? false,
            upToDate: batch[name]?.upToDate ?? false,
          },
        ]),
      ),
    },
  );

  if (generationOutputs !== undefined) Object.assign(request, { generationOutputs });

  yield* projection.commit.apply(request).pipe(
    Effect.catchTag("HandlerFailed", (failure) =>
      // SAFETY: this wrapper was made from this declaration's handler error immediately above.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: HandlerFailed was built from this declaration's error E above; the shared Commit wrapper erases E.
      Effect.fail(failure.error as E),
    ),
  );

  // SAFETY: every Commit settles a Result of the shared union; settled() reads the encoded state and wake request.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Declarations produce the Commit Result union; the generic Result erases it.
  const stored = settled(next, result as Settled);

  // After a gone input, report the state that the final unit committed, even though forget deletes the record.
  if (gone) yield* forget(projection);

  return {
    status: gone ? "source-closed" : "progress",
    units: 1,
    items: count,
    offsets: offsetsOf<Inputs>(next),
    encoded: stored.state,
    wakeAt: Option.fromUndefinedOr(stored.wakeAt),
    dueOnly,
  };
});

/** Restore and adapt one input unit; the Commit owns every write. */
export const pass = <Inputs extends InputMap, E, R, Q, Result, P, OR = never>(
  projection: Executable<Inputs, E, R, Q, Result, P, unknown, OR>,
): Effect.Effect<
  PassResult<Inputs>,
  E | ProjectionFault,
  Exclude<R, P> | Q | OR | InputServices<Inputs>
> =>
  Effect.map(
    step(projection),
    ({ encoded: _encoded, wakeAt: _wakeAt, dueOnly: _dueOnly, ...result }) => result,
  );

/** Internal: repeats pass until caught up, closed, or limited. At most one empty due
 * unit runs per cycle, so a handler returning a past deadline cannot loop forever.
 * The caller validates options. */
export const catchUp = Effect.fnUntraced(function* <
  Inputs extends InputMap,
  E,
  R,
  Q,
  Result,
  P,
  OR = never,
>(
  projection: Executable<Inputs, E, R, Q, Result, P, unknown, OR>,
  options: RunOptions,
  context?: RunContext,
): Effect.fn.Return<
  Cycle<Inputs>,
  E | ProjectionFault,
  Exclude<R, P> | Q | OR | InputServices<Inputs>
> {
  const cap = options.limit ?? Number.POSITIVE_INFINITY;
  let units = 0;
  let items = 0;
  let offsets: Offsets<Inputs>;
  let encoded: string | undefined;
  let wakeAt: Option.Option<number>;
  let allowEmptyDue = true;

  do {
    const result = yield* step(projection, context, allowEmptyDue);

    if (result.dueOnly) allowEmptyDue = false;
    units += result.units;
    items += result.items;
    offsets = result.offsets;
    encoded = result.encoded;
    wakeAt = result.wakeAt;

    if (result.status !== "progress")
      return { status: result.status, units, items, offsets, encoded, wakeAt };
  } while (units < cap);

  return { status: "limit-reached", units, items, offsets, encoded, wakeAt };
});

/** Internal: a cycle with its state decoded once. It reads no checkpoint. */
export const progressOf = <Inputs extends InputMap, S>(
  projection: Decodable<S>,
  { encoded, ...cycle }: Cycle<Inputs>,
): Effect.Effect<Progress<StateValue<S>, Inputs>, ProjectionFault> =>
  Effect.map(stateOf(projection, encoded), (state) => ({ ...cycle, state }));

/**
 * Repeats pass until caught up, closed, or limited, then decodes the state of the last
 * pass once. Recorded wakes run when due; this call does not wait for a future wake.
 * At most one due unit without input runs per cycle. After a gone input, the result holds the state that the final unit
 * committed, although the kernel then deletes the record. Use one writer per key.
 */
export const run = Effect.fn("Projection.run")(function* <
  Inputs extends InputMap,
  E,
  R,
  Q,
  Result,
  P,
  S = never,
  OR = never,
>(
  projection: Executable<Inputs, E, R, Q, Result, P, S, OR>,
  options: RunOptions = {},
): Effect.fn.Return<
  Progress<StateValue<S>, Inputs>,
  E | ProjectionFault,
  Exclude<R, P> | Q | OR | InputServices<Inputs>
> {
  yield* validateOptions(options);

  return yield* progressOf(projection, yield* catchUp(projection, options));
});
