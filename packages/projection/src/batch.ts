import { Record } from "effect";
import type { Offset, StreamAddress, Streamsy } from "@streamsy/core";
import type { InputOffset } from "@streamsy/core";

/** Declaration order of the map is the read and item order of every pass. */
export type InputMap = Record<string, Streamsy.Address<unknown, unknown>>;

/** What an input does when a trim removed messages that it has not read. */
export type OnOffsetGone = "fail" | "restart";

export type ItemOf<Address> = Address extends StreamAddress.StreamAddress<infer A> ? A : never;

export interface Slice<A> {
  /**
   * Cursor the read started after: `"-1"` before the binding has read the input, and after a
   * restart with `onOffsetGone`. A page with only skipped State changes can still advance.
   */
  readonly from: InputOffset;
  readonly items: ReadonlyArray<A>;
  /**
   * One storage offset per item, also the read cursor just after that item.
   * A skipped State change has no entry here, so the last item can precede
   * nextOffset. Undefined when the reader does not provide storage offsets.
   */
  readonly offsets?: ReadonlyArray<Offset>;
  /** `"-1"` only when nothing was read from a binding that has not read the input yet. */
  readonly nextOffset: InputOffset;
  readonly upToDate: boolean;
  readonly closed: boolean;
  /** The input is gone. This final unit is followed by forgetting the binding. */
  readonly gone?: boolean;
}

export type Slices<Inputs extends InputMap> = {
  readonly [K in keyof Inputs]: Slice<ItemOf<Inputs[K]>>;
};

/** One item tagged with its input; `index` is its position in the whole unit. */
export type Entry<Inputs extends InputMap> = {
  readonly [K in keyof Inputs]: {
    readonly input: K;
    readonly item: ItemOf<Inputs[K]>;
    readonly index: number;
    /** Storage offset of this item; reading from it resumes after the item. Absent over HTTP. */
    readonly offset?: Offset;
  };
}[keyof Inputs];

/** An input that was skipped this pass: nothing read, nothing known beyond its cursor. */
export const emptySlice = <A>(from: InputOffset): Slice<A> => ({
  from,
  items: [],
  offsets: [],
  nextOffset: from,
  upToDate: false,
  closed: false,
});

/** A slice with no items that shows the cursor and `upToDate` flag of an earlier read. */
export const quietSlice = <A>(quiet: {
  readonly from: InputOffset;
  readonly nextOffset: InputOffset;
  readonly upToDate: boolean;
}): Slice<A> => ({
  ...emptySlice<A>(quiet.from),
  nextOffset: quiet.nextOffset,
  upToDate: quiet.upToDate,
});

export type InputServices<Inputs extends InputMap> = Inputs[keyof Inputs]["stream"]["Identifier"];

/** Iteration preserves the union of the declared input stream requirements. */
export const inputEntries = <Inputs extends InputMap>(inputs: Inputs) =>
  // SAFETY: every iterated address comes from Inputs; its key is in the mapped union.
  Record.toEntries(inputs) as Array<[string, Streamsy.Address<unknown, InputServices<Inputs>>]>;
