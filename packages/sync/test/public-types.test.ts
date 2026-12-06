/** The public types of `@streamsy/sync` after step 3 of the sync redesign. */
import type { DurableState, Frontier, InputOffset, InvalidStreamParams } from "@streamsy/core";
import type { Streams } from "@streamsy/core/protocol";
import type { ViewDataFault } from "@streamsy/views";
import { Effect, Schema, type Stream } from "effect";
import type { HttpClientError } from "effect/http";
import { expectTypeOf, test } from "vitest";
import { MutationOutcomeUnknown, Sync, SyncClosed, SyncStreamFault } from "../src/index.ts";
import type { Live } from "../src/effect-ui/index.ts";

class Refused extends Schema.TaggedError<Refused, { readonly brand: unique symbol }>()("Refused", {
  why: Schema.String,
}) {}

// oxlint-disable-next-line typescript/no-generated-empty-object-type -- The args type of a mutation without codecs.
type NoArgs = Record<never, never>;

declare const httpError: HttpClientError.HttpClientError;

declare const refuses: boolean;

// Type positions only. The tests never call them.
declare const engine: Sync.Engine["Service"];

declare const listAll: Sync.Query<NoArgs, ReadonlyArray<never>>;

const save = Sync.mutation({
  name: "save",
  args: { id: Schema.String },
  error: Schema.Never,
  optimistic: () => {},
  send: () => Effect.fail(httpError),
});

const refuse = Sync.mutation({
  name: "refuse",
  error: Refused,
  optimistic: () => {},
  send: () => (refuses ? Effect.fail(httpError) : Effect.fail(new Refused({ why: "no" }))),
});

test("mutate of a mutation that never refuses fails with Sync.MutateError only", () => {
  expectTypeOf(save).toEqualTypeOf<Sync.Mutation<{ readonly id: string }>>();

  // `send` fails with an HttpClientError. That type does not reach `mutate`.
  expectTypeOf(() => engine.mutate(save, { id: "a" })).returns.toEqualTypeOf<
    Effect.Effect<void, Sync.MutateError>
  >();
});

test("the error unions name the error classes", () => {
  expectTypeOf<Sync.EntryError>().toEqualTypeOf<SyncClosed | InvalidStreamParams>();

  expectTypeOf<Sync.ResultError>().toEqualTypeOf<SyncClosed | SyncStreamFault | ViewDataFault>();

  // Step 4 adds MutationUnconfirmed.
  expectTypeOf<Sync.MutateError>().toEqualTypeOf<
    SyncClosed | InvalidStreamParams | SyncStreamFault | MutationOutcomeUnknown
  >();

  expectTypeOf(() => engine.entry(listAll, {})).returns.toEqualTypeOf<
    Effect.Effect<Sync.EntryHandle<ReadonlyArray<never>>, Sync.EntryError>
  >();

  expectTypeOf<Sync.EntryHandle<unknown>["results"]>().toEqualTypeOf<
    Stream.Stream<Sync.Result<unknown>, Sync.ResultError>
  >();

  expectTypeOf(() => engine.watch(listAll, {})).returns.toEqualTypeOf<
    Stream.Stream<Sync.Result<ReadonlyArray<never>>, Sync.EntryError | Sync.ResultError>
  >();
});

test("the error classes are values with a tag, a message and isRetryable", () => {
  expectTypeOf<SyncClosed["_tag"]>().toEqualTypeOf<"SyncClosed">();
  expectTypeOf<SyncStreamFault["_tag"]>().toEqualTypeOf<"SyncStreamFault">();
  expectTypeOf<MutationOutcomeUnknown["_tag"]>().toEqualTypeOf<"MutationOutcomeUnknown">();

  expectTypeOf<SyncClosed["message"]>().toBeString();
  expectTypeOf<SyncStreamFault["isRetryable"]>().toBeBoolean();
  expectTypeOf<MutationOutcomeUnknown["isRetryable"]>().toBeBoolean();

  // The reason union is exactly core's follow and head failures.
  expectTypeOf<SyncStreamFault["reason"]>().toEqualTypeOf<
    Streams.FollowFailure | Streams.HeadFailure
  >();

  expectTypeOf<Sync.FailureRecord["error"]>().toEqualTypeOf<
    SyncStreamFault | MutationOutcomeUnknown | ViewDataFault
  >();

  expectTypeOf<Sync.Status["lastFailure"]>().toEqualTypeOf<Sync.FailureRecord | undefined>();
});

test("the second type parameter of a mutation is the refusal type", () => {
  expectTypeOf(refuse).toEqualTypeOf<Sync.Mutation<NoArgs, Refused>>();

  expectTypeOf(() => engine.mutate(refuse, {})).returns.toEqualTypeOf<
    Effect.Effect<void, Refused | Sync.MutateError>
  >();

  // A mutation that refuses is not a mutation that never refuses.
  expectTypeOf(refuse).not.toExtend<Sync.Mutation<NoArgs>>();
});

test("Txid, Confirmation and Answer are types", () => {
  expectTypeOf<Sync.Txid>().toEqualTypeOf<{ readonly _tag: "Txid"; readonly txid: string }>();

  expectTypeOf<Sync.Confirmation>().toEqualTypeOf<Frontier.Token | Sync.Txid>();

  expectTypeOf<Sync.Answer>().toEqualTypeOf<
    Sync.Confirmation | ReadonlyArray<Sync.Confirmation> | void
  >();
});

test("Result.offsets has the offset type of Commit.offsets", () => {
  expectTypeOf<Sync.Result<unknown>["offsets"]>().toEqualTypeOf<
    Readonly<Record<string, InputOffset>>
  >();

  expectTypeOf<Sync.Result<unknown>["offsets"]>().toEqualTypeOf<Sync.Commit["offsets"]>();
});

test("the types that public signatures use are exported", () => {
  expectTypeOf<Sync.Args<{ readonly id: typeof Schema.String }>>().toEqualTypeOf<{
    readonly id: string;
  }>();

  expectTypeOf<Sync.ArgCodecs>().toEqualTypeOf<Readonly<Record<string, Schema.Top>>>();

  expectTypeOf<Sync.CollectionTx<{ readonly id: string }>["get"]>().returns.toEqualTypeOf<
    { readonly id: string } | undefined
  >();

  expectTypeOf<Sync.Collections<DurableState.Collections>>().toBeObject();

  expectTypeOf<Sync.TxParams<Parameters<Sync.Tx["at"]>[0]>>().toExtend<ReadonlyArray<unknown>>();

  expectTypeOf<Sync.Views>().toEqualTypeOf<Readonly<Record<string, Sync.ReaderView>>>();

  expectTypeOf<Sync.Rows<Sync.Views>>().toExtend<
    Readonly<Record<string, ReadonlyArray<unknown>>>
  >();

  expectTypeOf<Sync.ReaderView>().toExtend<Sync.ViewSpec<Sync.ArgCodecs, Sync.ReaderView>>();
});

test("names removed in the redesign do not compile", () => {
  // @ts-expect-error `Sync.Settled` is removed. Use `void`.
  expectTypeOf<Sync.Settled>().toBeVoid();

  // @ts-expect-error `Sync.Token` is removed. Use `Frontier.Token` from `@streamsy/core`.
  expectTypeOf<Sync.Token>().toBeObject();

  // @ts-expect-error `Sync.token` is removed. Use `Frontier.token` from `@streamsy/core`.
  expectTypeOf(Sync.token).toBeFunction();

  // @ts-expect-error `Sync.Failure` is removed. Use the error classes.
  expectTypeOf<Sync.Failure>().toBeObject();

  // @ts-expect-error `Live.Result` is removed. Use `Sync.Result<ReadonlyArray<Row>>`.
  expectTypeOf<Live.Result<unknown>>().toBeObject();
});
