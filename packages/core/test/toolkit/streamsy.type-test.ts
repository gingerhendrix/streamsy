/** Named toolkit failures and the stream service's codec requirements. */
import { Context, Effect, Schema, type Stream } from "effect";
import type {
  AppendFailure,
  ReadFailure,
  FollowFailure,
  CreateFailure,
  HeadFailure,
  RemoveFailure,
  InvalidAppendRequest,
  InvalidEpochSeq,
  OffsetMismatch,
  StaleEpoch,
  ProducerGap,
} from "../../src/index.ts";
import { Offset, Streamsy } from "../../src/index.ts";
import type { AppendResult, CreateResult, HeadResult } from "../../src/protocol/results.ts";
import type { AppendBaseError } from "../../src/protocol/errors.ts";
import type { StreamsFault, EncodeFault, InvalidStreamParams } from "../../src/fault.ts";
import type { Batch, Folded, Collected, Decided, LiveBatch } from "../../src/toolkit/streams.ts";

type Equal<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false;

type ProducerOptions = {
  producer: { producerId: string; producerEpoch: number; producerSeq: number };
};

export const noCallerBugs: Equal<
  Extract<AppendFailure<{}>, InvalidAppendRequest | InvalidEpochSeq | OffsetMismatch>,
  never
> = true;

export const producerRejections: Equal<
  Extract<
    AppendFailure<ProducerOptions>,
    InvalidEpochSeq | OffsetMismatch | StaleEpoch | ProducerGap
  >,
  StaleEpoch | ProducerGap
> = true;

export const maybeOptions: Equal<
  AppendFailure,
  AppendBaseError | OffsetMismatch | StaleEpoch | ProducerGap | StreamsFault | EncodeFault
> = true;

class DecodeService extends Context.Service<DecodeService, {}>()("DecodeService") {}

class EncodeService extends Context.Service<EncodeService, {}>()("EncodeService") {}

class Refused extends Schema.TaggedError<Refused, { readonly brand: unique symbol }>()(
  "Refused",
  {},
) {}

declare const api: Streamsy.StreamFamily<
  { group: string },
  { n: number },
  DecodeService,
  EncodeService
>;

const params = { group: "events" };

const read = api.at(params).read();

const follow = api.at(params).follow();

const fold = api.at(params).fold(
  () => 0,
  (sum, item) => sum + item.n,
);

const collect = api.at(params).collect();

const append = api.at(params).append([{ n: 1 }]);

const conditional = api.at(params).append([{ n: 1 }], { expectedOffset: Offset.make("0") });

// @ts-expect-error `expectedOffset` takes an `Offset`, not any string
export const unbrandedExpected = api.at(params).append([{ n: 1 }], { expectedOffset: "tail" });

const create = api.at(params).create();

const fork = api.at(params).fork(params);

const head = api.at(params).head();

const remove = api.at(params).remove();

const readNext = api.at(params).readNext({ offset: "now" });

// @ts-expect-error `offset` takes `-1`, `now` or an `Offset`, not any string
export const unbrandedStart = api.at(params).readNext({ offset: "tail" });

const decide = api.at(params).decide({
  initial: () => 0,
  fold: (sum, item) => sum + item.n,
  decide: (sum) =>
    sum > 0 ? Effect.fail(new Refused()) : Effect.succeed({ value: sum, items: [{ n: sum }] }),
});

export const readType: Equal<
  typeof read,
  Stream.Stream<Batch<{ n: number }>, ReadFailure | InvalidStreamParams, DecodeService>
> = true;

export const followType: Equal<
  typeof follow,
  Stream.Stream<Batch<{ n: number }>, FollowFailure | InvalidStreamParams, DecodeService>
> = true;

export const foldType: Equal<
  typeof fold,
  Effect.Effect<Folded<number>, ReadFailure | InvalidStreamParams, DecodeService>
> = true;

export const collectType: Equal<
  typeof collect,
  Effect.Effect<Collected<{ n: number }>, ReadFailure | InvalidStreamParams, DecodeService>
> = true;

export const appendType: Equal<
  typeof append,
  Effect.Effect<AppendResult, AppendFailure<{}> | InvalidStreamParams, EncodeService>
> = true;

export const conditionalType: Equal<
  typeof conditional,
  Effect.Effect<
    AppendResult,
    AppendFailure<{ expectedOffset: Offset }> | InvalidStreamParams,
    EncodeService
  >
> = true;

export const createType: Equal<
  typeof create,
  Effect.Effect<CreateResult, CreateFailure | InvalidStreamParams>
> = true;

export const forkType: Equal<
  typeof fork,
  Effect.Effect<CreateResult, CreateFailure | InvalidStreamParams>
> = true;

export const headType: Equal<
  typeof head,
  Effect.Effect<HeadResult, HeadFailure | InvalidStreamParams>
> = true;

export const removeType: Equal<
  typeof remove,
  Effect.Effect<void, RemoveFailure | InvalidStreamParams>
> = true;

export const readNextType: Equal<
  typeof readNext,
  Effect.Effect<LiveBatch<{ n: number }>, FollowFailure | InvalidStreamParams, DecodeService>
> = true;

export const decideType: Equal<
  typeof decide,
  Effect.Effect<
    Decided<number>,
    ReadFailure | AppendFailure<{ expectedOffset: Offset }> | InvalidStreamParams | Refused,
    DecodeService | EncodeService
  >
> = true;
