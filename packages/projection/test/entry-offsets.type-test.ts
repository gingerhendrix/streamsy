import type { InputOffset, Offset, Streamsy } from "@streamsy/core";
import type { Entry, Slice } from "@streamsy/projection";

type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type Assert<T extends true> = T;

export type OffsetChecks = [
  Assert<Same<Entry<{ input: Streamsy.Address<number, never> }>["offset"], Offset | undefined>>,
  Assert<Same<Slice<number>["offsets"], ReadonlyArray<Offset> | undefined>>,
  Assert<Same<Slice<number>["from"], InputOffset>>,
  Assert<Same<Slice<number>["nextOffset"], InputOffset>>,
];
