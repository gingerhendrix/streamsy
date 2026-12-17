import {
  acceptedKey,
  frontierOutputs,
  frontierResult,
  frontierStreamResult,
  unitFrontiers,
} from "./frontier.ts";
/* oxlint-disable typescript/no-misused-spread -- CheckpointRecord and Range are Schema.Struct plain data records. */
import { Array, Clock, Effect, Option, Predicate, Record } from "effect";
import {
  inputEntries,
  emptySlice,
  quietSlice,
  type InputServices,
  type InputMap,
  type Slice,
  type Slices,
} from "./batch.ts";
import {
  adoptedStarts,
  advance,
  rangesOf,
  restore,
  type CheckpointRecord,
  type Identity,
} from "./checkpoint-store.ts";
import type { InputOffset, Offset } from "@streamsy/core";
import { HandlerFailed, type Pending } from "./write/model.ts";
import {
  withState as settled,
  type ResolvedOutput,
  type Result as Settled,
} from "./write/internal.ts";
import { apply, isPinned, loader } from "./write/path.ts";
import { forget } from "./forget.ts";
import { ProjectionFault, InvalidRecord } from "./fault.ts";
import type { Executable } from "./executable.ts";
import type { Runnable, BoundError, BoundInputs, BoundServices, BoundStateValue } from "./bound.ts";
import { readInputs, reproduce, validateOptions, type RunOptions } from "./read.ts";
import {
  offsetsOf,
  stateOf,
  type Decodable,
  type Offsets,
  type Snapshot,
  type StateValue,
} from "./snapshot.ts";
import { canonicalParams, unitOf, type QuietSlice, type Range, type Unit } from "./unit.ts";
import { START } from "./stored-offset.ts";
import { boundOutputs } from "./outputs.ts";
import {
  ProjectionGenerationAttribute,
  ProjectionIdAttribute,
  ProjectionInputsAttribute,
  ProjectionParamsAttribute,
} from "@streamsy/core/internal";
import { GenerationOutputs } from "./per-generation.ts";

/** The parts of a pin that only `reproduce` reads. */
interface PinChecks {
  firstOffset?: Offset;
  horizon?: Offset;
}

const pinChecks = (firstOffset: Offset | undefined, horizon: Offset | undefined) => {
  const checks: PinChecks = {};

  if (firstOffset !== undefined) checks.firstOffset = firstOffset;

  if (horizon !== undefined) checks.horizon = horizon;

  return checks;
};

/** The result of one `pass`: one committed unit (`committed`), or no input or wake to commit. */
export interface PassResult<Inputs extends InputMap = InputMap> {
  readonly status: "committed" | "caught-up" | "source-closed";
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

/** Internal: the ranges of a read, and the inputs that it only moved off `"-1"`. */
export interface UnitRanges {
  readonly adopted: Record<string, Range>;
  readonly ranges: Record<string, Range>;
}

/**
 * Internal: the ranges of a unit read as `slices`, and the inputs that a first read moved off
 * `"-1"` with no messages. Those adopted starts form no range, so the unit, its key, a pin and a
 * frontier row see no movement. An input that restarted after a trim does form one, also with no
 * messages left: the handler must learn of it. `run` and `current` select the ranges of a read
 * the same way.
 */
export const unitRanges = (
  slices: Record<string, Slice<unknown>>,
  counts: Record<string, number>,
  restarted: ReadonlySet<string>,
): UnitRanges => {
  const adopted = Record.filter(
    adoptedStarts(slices, counts),
    (_range, name) => !restarted.has(name),
  );

  return {
    adopted,
    ranges: Record.filter(rangesOf(slices), (_range, name) => !Record.has(adopted, name)),
  };
};

/** Internal: the accepted offsets after a unit. Adopted starts move as well as the ranges. */
export const advanceUnit = (
  inputs: Record<string, InputOffset>,
  { adopted, ranges }: UnitRanges,
): Record<string, InputOffset> => advance(advance(inputs, adopted), ranges);

/**
 * Internal: whether the record holds the close of input `name`. Only an own `true` counts, so an
 * input named like an `Object.prototype` member, such as `constructor`, still gets its close.
 */
const closeRecorded = (record: CheckpointRecord, name: string): boolean =>
  Option.exists(Record.get(record.closed ?? {}, name), (closed) => closed);

/** Internal: the accepted offset of input `name`, read as an own key, or `"-1"`. */
const committedOffset = (record: CheckpointRecord, name: string): InputOffset =>
  Option.getOrElse(Record.get(record.inputs, name), () => START);

/**
 * Internal: one pass with every span in it, the pass span included, carrying the
 * projection id. The other pass attributes stay on the pass span.
 */
const traced = <A, E, R>(projection: Identity, pass: Effect.Effect<A, E, R>) =>
  Effect.annotateSpans(pass, ProjectionIdAttribute, projection.id);

/**
 * Internal: the attributes of a pass span. Identity only, never items or state. All of it
 * is known before the pass reads. A binding without params has no params attribute, rather
 * than an undefined one.
 */
const passAttributes = (projection: Identity) =>
  Record.filter(
    {
      [ProjectionIdAttribute]: projection.id,
      [ProjectionInputsAttribute]: Array.map(Record.values(projection.inputs), (input) => input.id),
      [ProjectionGenerationAttribute]: projection.generation,
      [ProjectionParamsAttribute]: Record.isEmptyRecord(projection.params)
        ? undefined
        : canonicalParams(projection.params),
    },
    Predicate.isNotUndefined,
  );

/**
 * The span of one pass. It starts with its attributes, so a pass interrupted before its
 * first step still ends a span that carries them.
 */
const passSpan = Effect.withSpan("Projection.pass", (projection: Identity) => ({
  attributes: passAttributes(projection),
}));

/**
 * Internal: one pass that also returns the encoded state it committed, or the stored
 * state when it found no input.
 */
const step = Effect.fnUntraced(function* <Inputs extends InputMap, E, R, Q, Result, OR = never>(
  projection: Executable<Inputs, E, R, Q, Result, unknown, OR>,
  context?: RunContext,
  allowEmptyDue = true,
): Effect.fn.Return<Step<Inputs>, E | ProjectionFault, R | Q | OR | InputServices<Inputs>> {
  context?.unit(undefined);

  const before = yield* restore(projection, loader(projection.writePath));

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

  if (pending !== undefined && !isPinned(projection.writePath))
    return yield* new ProjectionFault({
      phase: "load",
      reason: new InvalidRecord({
        message: `Projection ${projection.id} has a pinned unit that its declaration cannot resume. Only process without transaction: true and the emit kinds pin a unit. Let the declaration that pinned it finish the unit before you add transaction: true or change the kind.`,
      }),
    });
  let batch: Slices<Inputs>;
  let counts: Record<string, number>;
  let firstOffsets: Record<string, Offset | undefined>;
  let horizons: Record<string, Offset | undefined>;
  let count = 0;
  let due = pending?.due;
  let dueOnly = pending !== undefined && due !== undefined && Record.isEmptyRecord(pending.ranges);
  // Inputs that a first read moved off "-1" with no messages. Saved with the unit, no range.
  let adopted: Record<string, Range> = {};
  // The ranges of a new read. A pinned unit takes its ranges from the pin instead.
  let readRanges: Record<string, Range> = {};

  if (pending === undefined && before.record.wakeAt !== undefined) {
    const now = yield* Clock.currentTimeMillis;

    if (before.record.wakeAt <= now) due = before.record.wakeAt;
  }

  if (pending !== undefined) {
    counts = Record.map(pending.ranges, (range) => range.count);
    firstOffsets = Record.map(pending.ranges, (range) => range.firstOffset);
    horizons = Record.map(pending.ranges, (range) => range.horizon);
    const slices: Record<string, Slice<unknown>> = {};

    for (const [name, address] of inputEntries(projection.inputs)) {
      const range = Record.get(pending.ranges, name);

      // A quiet input keeps the slice of the first attempt. A pin without it gets an empty one.
      if (Option.isNone(range))
        slices[name] = Option.match(Record.get(pending.quiet ?? {}, name), {
          onNone: () => emptySlice(committedOffset(before.record, name)),
          onSome: (quiet) => quietSlice(quiet),
        });
      else {
        const read = yield* reproduce(name, address, range.value);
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
      projection.onOffsetGone,
    );

    batch = read.slices;
    count = read.items;
    counts = read.counts;
    firstOffsets = read.firstOffsets;
    horizons = read.horizons;

    // Whether the read is a unit even if it found no messages.
    const settles = Array.some(
      Record.toEntries<string, Slice<unknown>>(batch),
      ([name, slice]) =>
        read.restarted.has(name) ||
        slice.gone === true ||
        (slice.closed && slice.upToDate && !closeRecorded(before.record, name)),
    );

    const empty = Record.isEmptyRecord(counts);
    ({ adopted, ranges: readRanges } = unitRanges(batch, counts, read.restarted));

    if (empty && !settles && (due === undefined || !allowEmptyDue))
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

    dueOnly = empty && !settles;

    if (dueOnly) {
      // Closed inputs have already contributed their terminal ranges. A wake alone
      // carries empty slices and no ranges, even when all inputs are closed.
      // SAFETY: every declared key is retained, and an empty slice fits every item codec.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Record.map erases mapped input keys while retaining every slice.
      batch = Record.map(batch, (_slice, name) =>
        emptySlice(committedOffset(before.record, name)),
      ) as Slices<Inputs>;
    }
  }

  const gone = Array.some(
    Record.values<string, Slice<unknown>>(batch),
    (slice) => slice.gone === true,
  );

  // The handler sees these ranges, so the pin's own `firstOffset` and `horizon` stay out of them.
  const ranges: Record<string, Range> =
    pending === undefined
      ? dueOnly
        ? {}
        : readRanges
      : Record.map(
          pending.ranges,
          ({ firstOffset: _firstOffset, horizon: _horizon, ...range }) => range,
        );

  const unit = unitOf(projection.id, projection.generation, projection.params, ranges, due);

  // The inputs with no range, as the handler sees them. A pin stores them beside the ranges, so
  // a retry shows the same slices without reading new data. A wake alone shows empty slices,
  // which a retry rebuilds without them.
  const quiet: Record<string, QuietSlice> = dueOnly
    ? {}
    : Record.fromEntries(
        Array.map(
          Array.filter(
            Record.toEntries<string, Slice<unknown>>(batch),
            ([name]) => !Record.has(ranges, name),
          ),
          ([name, slice]): [string, QuietSlice] => [
            name,
            { from: slice.from, nextOffset: slice.nextOffset, upToDate: slice.upToDate },
          ],
        ),
      );

  context?.unit(unit);

  const { pending: _pending, wakeAt: _wakeAt, ...record } = before.record;
  const closed = { ...record.closed };

  for (const [name, slice] of Record.toEntries<string, Slice<unknown>>(batch)) {
    if (slice.closed && slice.upToDate) closed[name] = true;
  }

  const next = {
    ...record,
    inputs: advanceUnit(record.inputs, { adopted, ranges }),
    closed,
  };

  if (gone) Object.assign(next, { ended: true });
  const outputs: Record<string, ResolvedOutput> = {};
  let generationOutputs: Map<string, ResolvedOutput> | undefined;

  for (const [name, address] of Record.toEntries(boundOutputs(projection))) {
    const service = yield* address.stream;
    const generation = projection[GenerationOutputs]?.get(name);
    const output = { address, service, generation };

    outputs[name] = output;

    if (generation !== undefined) (generationOutputs ??= new Map()).set(name, output);
  }

  // One set of rows for either destination: `frontier: true` or a frontier stream. The rows
  // depend on the unit and its inputs alone, so a write path can know them before the handler.
  const rows =
    projection.accepted === undefined && frontierOutputs(projection) === undefined
      ? []
      : unitFrontiers(projection.inputs, unit, batch, before.record.closed);

  let prepared: unknown;
  // The last result of `run`. The write path stores the state of the run that it lands.
  let result: Result | undefined;

  const processed = Effect.suspend(() =>
    projection.process(batch, unit, before.record.state, prepared, context?.attempt ?? 1),
  ).pipe(
    Effect.map((value) => {
      const frontier = frontierOutputs(projection);

      if (projection.accepted === undefined && frontier === undefined) return value;

      // SAFETY: build validates an output-writing path before installing kernel outputs.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- The kernel adds outputs while retaining the handler's encoded state.
      const handled = value as Settled;

      const withFrontier =
        frontier === undefined ? handled : frontierResult(handled, frontier, rows);

      const enriched =
        projection.accepted === undefined
          ? withFrontier
          : frontierStreamResult(withFrontier, projection.accepted, rows);

      // SAFETY: only the two output-writing paths consume this enriched result.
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

  // SAFETY: the runner requires R from its caller; the path runs the handler in the same Effect context.
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion, typescript/no-unsafe-type-assertion -- The pending request erases R, which the runner's caller provides; see SAFETY.
  const run = processed as Effect.Effect<Result, HandlerFailed>;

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

  const request: Pending<Result> = {
    key: projection,
    unit,
    loaded: before.loaded,
    next,
    run,
    outputs,
    prepare,
    ranges: Record.fromEntries(
      Array.map(Record.toEntries(ranges), ([name, range]) => [
        name,
        {
          ...range,
          count: Option.getOrElse(Record.get(counts, name), () => 0),
          ...pinChecks(
            Option.getOrUndefined(Record.get(firstOffsets, name)),
            Option.getOrUndefined(Record.get(horizons, name)),
          ),
          closed: batch[name]?.closed ?? false,
          upToDate: batch[name]?.upToDate ?? false,
        },
      ]),
    ),
  };

  if (generationOutputs !== undefined) Object.assign(request, { generationOutputs });

  if (!Record.isEmptyRecord(quiet)) Object.assign(request, { quiet });

  if (projection.accepted !== undefined)
    Object.assign(request, { knownOutputs: rows.length === 0 ? [] : [acceptedKey] });

  // SAFETY: every declaration's handler returns a Result of the shared union.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Declarations produce the Result union; the generic Result erases it.
  yield* apply(projection.writePath, request as Pending<Settled>).pipe(
    Effect.catchTag("HandlerFailed", (failure) =>
      // SAFETY: this wrapper was made from this declaration's handler error immediately above.
      // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: HandlerFailed was built from this declaration's error E above; the shared write path erases E.
      Effect.fail(failure.error as E),
    ),
  );

  // SAFETY: every write path settles a Result of the shared union; settled() reads the encoded state and wake request.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: Declarations produce the Result union; the generic Result erases it.
  const stored = settled(next, result as Settled);

  // After a gone input, report the state that the final unit committed, even though forget deletes the record.
  if (gone) yield* forget(projection);

  return {
    status: gone ? "source-closed" : "committed",
    units: 1,
    items: count,
    offsets: offsetsOf<Inputs>(next),
    encoded: stored.state,
    wakeAt: Option.fromUndefinedOr(stored.wakeAt),
    dueOnly,
  };
}, passSpan);

/** Internal: `pass`, typed by the binding's parameters. */
const passBinding = <Inputs extends InputMap, E, R, Q, Result, OR = never>(
  projection: Executable<Inputs, E, R, Q, Result, unknown, OR>,
): Effect.Effect<PassResult<Inputs>, E | ProjectionFault, R | Q | OR | InputServices<Inputs>> =>
  Effect.map(
    traced(projection, step(projection)),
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
  OR = never,
>(
  projection: Executable<Inputs, E, R, Q, Result, unknown, OR>,
  options: RunOptions,
  context?: RunContext,
): Effect.fn.Return<Cycle<Inputs>, E | ProjectionFault, R | Q | OR | InputServices<Inputs>> {
  const cap = options.limit ?? Number.POSITIVE_INFINITY;
  let units = 0;
  let items = 0;
  let offsets: Offsets<Inputs>;
  let encoded: string | undefined;
  let wakeAt: Option.Option<number>;
  let allowEmptyDue = true;

  do {
    const result = yield* traced(projection, step(projection, context, allowEmptyDue));

    if (result.dueOnly) allowEmptyDue = false;
    units += result.units;
    items += result.items;
    offsets = result.offsets;
    encoded = result.encoded;
    wakeAt = result.wakeAt;

    if (result.status !== "committed")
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

/** Internal: `run`, typed by the binding's parameters. */
const runBinding = Effect.fn("Projection.run")(function* <
  Inputs extends InputMap,
  E,
  R,
  Q,
  Result,
  S = never,
  OR = never,
>(
  projection: Executable<Inputs, E, R, Q, Result, S, OR>,
  options: RunOptions = {},
): Effect.fn.Return<
  Progress<StateValue<S>, Inputs>,
  E | ProjectionFault,
  R | Q | OR | InputServices<Inputs>
> {
  yield* validateOptions(options);

  return yield* progressOf(projection, yield* catchUp(projection, options));
});

/**
 * Repeats pass until caught up, closed, or limited, then decodes the state of the last
 * pass once. Recorded wakes run when due; this call does not wait for a future wake.
 * At most one due unit without input runs per cycle. After a gone input, the result holds the state that the final unit
 * committed, although the kernel then deletes the record. Use one writer per key.
 * The result types come from the binding `B`, so a helper over `B extends Projection.Bound`
 * keeps them.
 */
export const run: <B extends Runnable>(
  projection: B,
  options?: RunOptions,
) => Effect.Effect<
  Progress<BoundStateValue<B>, BoundInputs<B>>,
  BoundError<B> | ProjectionFault,
  BoundServices<B>
> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete B, the Bound* types read the same parameters that runBinding infers from B. TS cannot relate them for a generic B.
  runBinding as never;

/**
 * Restores and adapts one input unit. The write path owns every write.
 * The result types come from the binding `B`, so a helper over `B extends Projection.Bound`
 * keeps them.
 */
export const pass: <B extends Runnable>(
  projection: B,
) => Effect.Effect<PassResult<BoundInputs<B>>, BoundError<B> | ProjectionFault, BoundServices<B>> =
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: For a concrete B, the Bound* types read the same parameters that passBinding infers from B. TS cannot relate them for a generic B.
  passBinding as never;
