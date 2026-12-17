import { Array, Effect, Option, Record } from "effect";
import {
  type InputOffset,
  Offset,
  type OffsetGone,
  type ReadMessage,
  type ReadResult,
  type StreamAddress,
  type StreamsFault,
  type Streamsy,
} from "@streamsy/core";
import {
  inputEntries,
  emptySlice,
  type Entry,
  type InputServices,
  type InputMap,
  type OnOffsetGone,
  type Slice,
  type Slices,
} from "./batch.ts";
import { decodeMessage, horizonOf, offsetsOf } from "@streamsy/core/internal";
import {
  ProjectionFault,
  HistoryUnavailable,
  RangeUnreproducible,
  inputNotFound,
  isInputLoss,
  InvalidRecord,
  InvalidSource,
} from "./fault.ts";
import { isOffset, START } from "./stored-offset.ts";
import { terminalOf, type PinnedRange } from "./unit.ts";

export interface RunOptions {
  /** Maximum checkpoint transactions per call; absent means run to completion. */
  readonly limit?: number;
}

/** A bad `limit` is a caller bug, so it is a defect that names the option and the value. */
export const validateOptions = (options: RunOptions) =>
  Effect.suspend(() =>
    options.limit === undefined || (Number.isSafeInteger(options.limit) && options.limit > 0)
      ? Effect.void
      : Effect.die(
          new RangeError(
            `Projection run option limit must be a positive safe integer, got ${String(options.limit)}`,
          ),
        ),
  );

export interface Read<A> {
  readonly slice: Slice<A>;
  /** Stored messages before filtering, used to reproduce a pinned range. */
  readonly count: number;
  /** The offset of the first stored message, when the reader gave offsets. */
  readonly firstOffset?: Offset | undefined;
  /** The trim point at the read, when the reader gave it and the stream has one. */
  readonly horizon?: Offset | undefined;
}

/**
 * One bounded read after `cursor`; retain input history and never reuse a deleted stream id. With
 * `"restart"`, a cursor below the trim point reads from the start, and the slice says so.
 */
export const readSlice = Effect.fn("Projection.readSlice")(function* <A, R>(
  input: string,
  address: Streamsy.Address<A, R>,
  cursor: InputOffset,
  onOffsetGone: OnOffsetGone = "fail",
): Effect.fn.Return<Read<A>, ProjectionFault, R> {
  const { wire: reader } = yield* address.stream;
  let from = cursor;

  const historyUnavailable = (cause?: OffsetGone) =>
    new ProjectionFault({
      phase: "read",
      input,
      reason: new HistoryUnavailable({
        message: `Required history of ${address.id} after ${from} is unavailable`,
        cause,
      }),
    });

  const storageFailure = (cause: StreamsFault) =>
    new ProjectionFault({ phase: "read", input, reason: cause });

  const result = yield* reader.read(address.id, { offset: from, touch: false }).pipe(
    Effect.catchTag("OffsetGone", (cause) => {
      if (onOffsetGone === "fail" || cursor === START) return Effect.fail(cause);
      from = START;

      return reader.read(address.id, { offset: START, touch: false });
    }),
    Effect.catchTags({
      InvalidReadRequest: (cause) =>
        new ProjectionFault({
          phase: "read",
          input,
          reason: new InvalidSource({ message: cause.message, cause }),
        }),
      StreamNotFound: (cause) =>
        new ProjectionFault({ phase: "read", input, reason: inputNotFound(address.id, cause) }),
      StreamGone: () => historyUnavailable(),
      OffsetGone: (cause) => historyUnavailable(cause),
      StorageFault: storageFailure,
      TransportFault: storageFailure,
    }),
  );

  // A read from the start has no earlier position to check against.
  if (
    from !== START &&
    (Offset.compare(result.nextOffset, from) < 0 ||
      (result.messages.length === 0 && result.nextOffset !== from))
  )
    return yield* historyUnavailable();

  if (result.nextOffset === from && (result.messages.length > 0 || !result.upToDate))
    return yield* new ProjectionFault({
      phase: "read",
      input,
      reason: new InvalidSource({ message: `Read of ${address.id} did not advance past ${from}` }),
    });
  const offsets = pageOffsets(result);
  const decoded = yield* decodeMessages(input, address, result.messages, offsets);

  const slice = {
    from,
    ...decoded,
    nextOffset: result.nextOffset,
    upToDate: result.upToDate,
    closed: result.closed,
  };

  return {
    slice,
    count: result.messages.length,
    firstOffset: offsets?.[0],
    horizon: trimPointOf(result),
  };
});

/** The trim point of the stream at a read. A remote read carries none. */
const trimPointOf = (result: ReadResult): Offset | undefined => {
  const horizon = horizonOf(result);

  return isOffset(horizon) ? horizon : undefined;
};

/** Empty reads know all their offsets; malformed metadata is treated as unavailable. */
const pageOffsets = (result: ReadResult): ReadonlyArray<Offset> | undefined => {
  if (result.messages.length === 0) return [];
  const offsets = offsetsOf(result);

  return offsets?.length === result.messages.length && Array.every(offsets, isOffset)
    ? offsets
    : undefined;
};

/**
 * A lost history is terminal only when a known input's head confirms it is gone.
 * A pinned unit is replayed with `reproduce` and never takes this path: a
 * removal between a pin and its append is a `range-unreproducible` fault.
 */
export const readOrGone = Effect.fn("Projection.readOrGone")(function* <A, R>(
  input: string,
  address: Streamsy.Address<A, R>,
  from: InputOffset,
  read: Effect.Effect<Read<A>, ProjectionFault, R>,
  seen: boolean,
): Effect.fn.Return<Read<A>, ProjectionFault, R> {
  return yield* read.pipe(
    Effect.catchTag("ProjectionFault", (fault) => {
      if (!seen || !isInputLoss(fault)) return Effect.fail(fault);

      return Effect.gen(function* () {
        const { wire } = yield* address.stream;

        const gone = yield* wire.head(address.id).pipe(
          Effect.as(false),
          Effect.catchTags({
            StreamNotFound: () => Effect.succeed(true),
            StreamGone: () => Effect.succeed(true),
          }),
          Effect.mapError((cause) => new ProjectionFault({ phase: "read", input, reason: cause })),
        );

        if (!gone) return yield* fault;

        return {
          slice: { ...emptySlice<A>(from), upToDate: true, closed: true, gone: true },
          count: 0,
        };
      });
    }),
  );
});

/** Decode failure is an input fault: the stored bytes do not match the declared codec. */
const decodeMessages = <A>(
  input: string,
  address: StreamAddress.StreamAddress<A>,
  messages: ReadonlyArray<ReadMessage>,
  offsets: ReadonlyArray<Offset> | undefined,
) =>
  Effect.gen(function* () {
    const items: A[] = [];
    const keptOffsets: Offset[] = [];

    for (const [index, message] of messages.entries()) {
      const decoded = yield* decodeMessage(address, message, index).pipe(
        Effect.mapError((cause) => new ProjectionFault({ phase: "read", input, reason: cause })),
      );

      if (Option.isNone(decoded)) continue;

      items.push(decoded.value);
      const offset = offsets?.[index];

      if (offset !== undefined) keptOffsets.push(offset);
    }

    return offsets === undefined ? { items } : { items, offsets: keptOffsets };
  });

/** Re-read server pages, retaining the pinned count and checking the boundary where available. */
export const reproduce = Effect.fn("Projection.reproduce")(function* <A, R>(
  input: string,
  address: Streamsy.Address<A, R>,
  range: PinnedRange,
): Effect.fn.Return<Read<A>, ProjectionFault, R> {
  const { wire: reader } = yield* address.stream;

  const unreproducible = (detail: string) =>
    new ProjectionFault({
      phase: "pin",
      input,
      reason: new RangeUnreproducible({
        message: `Pinned range of ${address.id} after ${range.from} cannot be reproduced: ${detail}`,
      }),
    });

  if (range.count === 0) {
    // An empty input closed before the first read moves from "-1" to its real offset, and so does
    // a restart after a trim that left no message.
    const moved = range.from === START && range.nextOffset !== START;
    const terminal = range.closed === true || range.gone === true;

    if (!moved && (range.from !== range.nextOffset || !terminal))
      return yield* unreproducible(
        "an empty pin must describe a restart, or a terminal outcome at the same offset",
      );

    const slice: Slice<A> = {
      ...emptySlice<A>(range.from),
      nextOffset: range.nextOffset,
      closed: range.closed === true,
      upToDate: true,
      ...terminalOf(range),
    };

    return { slice, count: 0 };
  }

  let messages: Array<ReadMessage> = [];
  let offsets: Array<Offset> | undefined = [];
  let cursor: InputOffset = range.from;
  let last: ReadResult | undefined;

  while (messages.length < range.count) {
    const page = yield* reader.read(address.id, { offset: cursor, touch: false }).pipe(
      Effect.catchTags({
        InvalidReadRequest: (cause) =>
          new ProjectionFault({
            phase: "pin",
            input,
            reason: new InvalidRecord({ message: cause.message, cause }),
          }),
        StreamNotFound: () => unreproducible("the input is missing"),
        StreamGone: () => unreproducible("the input is gone"),
        OffsetGone: () => unreproducible("the input no longer has the range"),
        StorageFault: (cause) => new ProjectionFault({ phase: "pin", input, reason: cause }),
        TransportFault: (cause) => new ProjectionFault({ phase: "pin", input, reason: cause }),
      }),
    );

    if (page.messages.length === 0) return yield* unreproducible("the input ended early");
    const horizon = trimPointOf(page);

    // A custom compact can put one message at the first offset of the range, in place of the one
    // that was there. The offsets are then the same, and only the trim point shows it.
    if (
      horizon !== undefined &&
      horizon !== range.horizon &&
      range.firstOffset !== undefined &&
      Offset.compare(horizon, range.firstOffset) >= 0
    )
      return yield* unreproducible(`the input was trimmed or compacted to ${horizon}`);
    const pageOffsetsValue = pageOffsets(page);

    if (offsets !== undefined && pageOffsetsValue !== undefined) offsets.push(...pageOffsetsValue);
    else offsets = undefined;
    messages.push(...page.messages);
    cursor = page.nextOffset;
    last = page;

    if (page.upToDate && messages.length < range.count)
      return yield* unreproducible("the input ended early");
  }

  if (last === undefined) return yield* unreproducible("the input ended early");

  if (messages.length === range.count) {
    if (cursor !== range.nextOffset)
      return yield* unreproducible(`the range ends at ${cursor}, not ${range.nextOffset}`);
  } else {
    messages = messages.slice(0, range.count);
    offsets = offsets?.slice(0, range.count);

    if (Offset.compare(cursor, range.nextOffset) < 0)
      return yield* unreproducible("the input is shorter than the pin");
  }

  // A compact that removed a message of the range puts a new offset first. A pin from before
  // `firstOffset` has only the end to check, where the count can still meet the same offset. A
  // remote read carries no message offsets, so only a local input has these checks.
  const first = offsets?.[0];

  if (first !== undefined && range.firstOffset !== undefined && first !== range.firstOffset)
    return yield* unreproducible(`its first message is at ${first}, not ${range.firstOffset}`);

  const end = offsets?.at(-1);

  if (end !== undefined && end !== range.nextOffset)
    return yield* unreproducible(`message ${range.count} is at ${end}, not ${range.nextOffset}`);

  const slice = {
    from: range.from,
    ...(yield* decodeMessages(input, address, messages, offsets)),
    nextOffset: range.nextOffset,
    upToDate: range.upToDate ?? (last.upToDate && cursor === range.nextOffset),
    closed: range.closed === true,
  };

  return { slice, count: messages.length };
});

export interface Pass<Inputs extends InputMap> {
  readonly slices: Slices<Inputs>;
  readonly items: number;
  readonly counts: Record<string, number>;
  /** The offset of the first stored message of each input whose reader gave offsets. */
  readonly firstOffsets: Record<string, Offset>;
  /** The trim point of each input whose reader gave one. */
  readonly horizons: Record<string, Offset>;
  /** The inputs that `onOffsetGone: "restart"` read from the start again. */
  readonly restarted: ReadonlySet<string>;
}

/** Read one server page per input in declaration order. */
export const readInputs = Effect.fn("Projection.readInputs")(function* <Inputs extends InputMap>(
  inputs: Inputs,
  offsets: Record<string, InputOffset>,
  seen = false,
  onOffsetGone: Readonly<Record<string, OnOffsetGone | undefined>> = {},
): Effect.fn.Return<Pass<Inputs>, ProjectionFault, InputServices<Inputs>> {
  const slices: Record<string, Slice<unknown>> = {};
  const counts: Record<string, number> = {};
  const firstOffsets: Record<string, Offset> = {};
  const horizons: Record<string, Offset> = {};
  const restarted = new Set<string>();
  let items = 0;

  for (const [name, address] of inputEntries(inputs)) {
    const from = offsets[name] ?? START;
    const policy = Option.getOrUndefined(Record.get(onOffsetGone, name));

    const read = yield* readOrGone(
      name,
      address,
      from,
      readSlice(name, address, from, policy),
      seen,
    );

    if (read.slice.from !== from) restarted.add(name);
    slices[name] = read.slice;
    items += read.slice.items.length;

    if (read.count > 0) counts[name] = read.count;

    if (read.firstOffset !== undefined) firstOffsets[name] = read.firstOffset;

    if (read.horizon !== undefined) horizons[name] = read.horizon;
  }

  // SAFETY: `slices` has exactly the keys of `inputs`, each read through that input's codec.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: TypeScript cannot correlate Object.entries keys with each decoded input codec.
  return { slices: slices as Slices<Inputs>, items, counts, firstOffsets, horizons, restarted };
});

/** Tagged items in declaration order, then stream order within each input. */
export const items = <Inputs extends InputMap>(
  batch: Slices<Inputs>,
): ReadonlyArray<Entry<Inputs>> => {
  const out: Array<{
    readonly input: string;
    readonly item: unknown;
    readonly index: number;
    readonly offset?: Offset;
  }> = [];

  for (const [input, slice] of Record.toEntries<string, Slice<unknown>>(batch)) {
    for (const [i, item] of slice.items.entries()) {
      const offset = slice.offsets?.[i];
      const entry = { input, item, index: out.length };
      out.push(offset === undefined ? entry : { ...entry, offset });
    }
  }

  // SAFETY: each entry's item was decoded by the codec of the input it is tagged with.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- SAFETY: TypeScript cannot correlate the tagged input key with its already decoded item.
  return out as ReadonlyArray<Entry<Inputs>>;
};
