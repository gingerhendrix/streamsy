/* oxlint-disable effecttsgo/strict-effect-provide -- Type positions only: the test never runs the provided effects. */
/** The public types of `@streamsy/sync` after step 5 of the sync redesign. */
import {
  type DurableState,
  type Frontier,
  type InputOffset,
  type InvalidStreamParams,
  type OffsetGone,
  Streamsy,
} from "@streamsy/core";
import type { Streams } from "@streamsy/core/protocol";
import type { ViewDataFault } from "@streamsy/views";
import {
  Context,
  Duration,
  Effect,
  type Layer,
  type Predicate,
  Schedule,
  Schema,
  Scope,
  type Stream,
} from "effect";
import type { HttpClientError } from "effect/http";
import { expect, expectTypeOf, test } from "vitest";
import {
  MutationOutcomeUnknown,
  MutationUnconfirmed,
  Sync,
  SyncClosed,
  SyncStreamFault,
} from "../src/index.ts";
import { Live } from "../src/effect-ui/index.ts";
import { Live as LiveTesting } from "../src/effect-ui/testing.ts";
import { Sync as Testing } from "../src/testing.ts";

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
  // `Sync.mutation` returns the interface with its precise `args` and `error` types, so the
  // value extends the interface rather than equals it.
  expectTypeOf(save).toExtend<Sync.Mutation<{ readonly id: string }>>();
  expectTypeOf<NonNullable<typeof save.args>["id"]>().toEqualTypeOf<typeof Schema.String>();

  // `send` fails with an HttpClientError. That type does not reach `mutate`.
  expectTypeOf(() => engine.mutate(save, { id: "a" })).returns.toEqualTypeOf<
    Effect.Effect<void, Sync.MutateError>
  >();
});

test("the error unions name the error classes", () => {
  expectTypeOf<Sync.EntryError>().toEqualTypeOf<SyncClosed | InvalidStreamParams>();

  expectTypeOf<Sync.ResultError>().toEqualTypeOf<SyncClosed | SyncStreamFault | ViewDataFault>();

  expectTypeOf<Sync.MutateError>().toEqualTypeOf<
    | SyncClosed
    | InvalidStreamParams
    | SyncStreamFault
    | MutationOutcomeUnknown
    | MutationUnconfirmed
  >();

  expectTypeOf(() => engine.entry(listAll, {})).returns.toEqualTypeOf<
    Effect.Effect<Sync.EntryHandle<ReadonlyArray<never>>, Sync.EntryError, Scope.Scope>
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
  expectTypeOf<MutationUnconfirmed["_tag"]>().toEqualTypeOf<"MutationUnconfirmed">();
  expectTypeOf<MutationUnconfirmed["streams"]>().toEqualTypeOf<ReadonlyArray<string>>();

  expectTypeOf<SyncClosed["message"]>().toBeString();
  expectTypeOf<SyncStreamFault["isRetryable"]>().toBeBoolean();
  expectTypeOf<MutationOutcomeUnknown["isRetryable"]>().toBeBoolean();

  // The reason union is exactly core's follow and head failures.
  expectTypeOf<SyncStreamFault["reason"]>().toEqualTypeOf<
    Streams.FollowFailure | Streams.HeadFailure
  >();

  expectTypeOf<Sync.FailureRecord["error"]>().toEqualTypeOf<
    SyncStreamFault | MutationOutcomeUnknown | MutationUnconfirmed | ViewDataFault
  >();

  expectTypeOf<Sync.Status["lastFailure"]>().toEqualTypeOf<Sync.FailureRecord | undefined>();
});

test("the second type parameter of a mutation is the refusal type", () => {
  expectTypeOf(refuse).toExtend<Sync.Mutation<NoArgs, Refused>>();
  expectTypeOf(refuse.error).toExtend<typeof Refused>();

  expectTypeOf(() => engine.mutate(refuse, {})).returns.toEqualTypeOf<
    Effect.Effect<void, Refused | Sync.MutateError>
  >();

  // A mutation that refuses is not a mutation that never refuses.
  expectTypeOf(refuse).not.toExtend<Sync.Mutation<NoArgs>>();
});

test("a mutation without error never refuses, and its error is Schema.Never", () => {
  const plain = Sync.mutation({
    name: "plain",
    optimistic: () => {},
    send: () => Effect.void,
  });

  expectTypeOf(plain).toExtend<Sync.Mutation<NoArgs>>();
  expectTypeOf<(typeof plain)["error"]["Type"]>().toBeNever();
  expect(plain.error).toBe(Schema.Never);

  expectTypeOf(() => engine.mutate(plain, {})).returns.toEqualTypeOf<
    Effect.Effect<void, Sync.MutateError>
  >();
});

test("the reason of a stream fault and the engine service have public names", () => {
  expectTypeOf<Sync.StreamFaultReason>().toEqualTypeOf<SyncStreamFault["reason"]>();
  expectTypeOf<Sync.StreamFaultReason>().toEqualTypeOf<
    Streams.FollowFailure | Streams.HeadFailure
  >();
  expectTypeOf<
    Extract<Sync.StreamFaultReason, { _tag: "OffsetGone" }>
  >().toEqualTypeOf<OffsetGone>();
  expect(Schema.is(Sync.StreamFaultReason)(new SyncClosed())).toBe(false);

  expectTypeOf<Sync.EngineService>().toEqualTypeOf<Sync.Engine["Service"]>();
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

  // @ts-expect-error `EntryHandle.release` is removed. Close the scope of `entry`.
  expectTypeOf<Sync.EntryHandle<unknown>["release"]>().toBeObject();

  // @ts-expect-error `engine.settled` is removed. Use `Sync.settled` from `@streamsy/sync/testing`.
  expectTypeOf<Sync.Engine["Service"]["settled"]>().toBeObject();

  // @ts-expect-error `PendingStatus.age` is removed. Compute it from `startedAt`.
  expectTypeOf<Sync.PendingStatus["age"]>().toBeNumber();

  // @ts-expect-error `Sync.settled` is only in `@streamsy/sync/testing`.
  expectTypeOf<typeof Sync.settled>().toBeObject();
});

test("the engine has statusChanges, and the status types match the design", () => {
  expectTypeOf<Sync.Engine["Service"]["statusChanges"]>().toEqualTypeOf<
    Stream.Stream<Sync.Status>
  >();

  expectTypeOf<Sync.StreamStatus>().toEqualTypeOf<{
    readonly id: string;
    readonly offset: InputOffset;
    readonly caughtUp: boolean;
    readonly online: boolean;
    readonly closed: boolean;
    readonly failure: SyncStreamFault | undefined;
  }>();

  expectTypeOf<Sync.PendingStatus>().toEqualTypeOf<{
    readonly txid: string;
    readonly mutation: string;
    readonly state: "sending" | "sent" | "unknown";
    readonly startedAt: number;
    readonly sentAt: number | undefined;
  }>();
});

test("Sync.settled needs MemoryHost, which only the memory layers provide", () => {
  expectTypeOf(Testing.settled).toEqualTypeOf<Effect.Effect<void, never, Testing.MemoryHost>>();

  const memory = Testing.layerMemory({ streams: Streamsy.group() });
  const live = Sync.layer({ streams: Streamsy.group() });

  expectTypeOf(Effect.provide(Testing.settled, memory)).toEqualTypeOf<Effect.Effect<void>>();

  // @ts-expect-error `Sync.layer` provides no MemoryHost, so `Sync.settled` still needs it.
  expectTypeOf(Effect.provide(Testing.settled, live)).toEqualTypeOf<Effect.Effect<void>>();

  expectTypeOf(LiveTesting.layerMemory({ streams: Streamsy.group(), queries: [] })).toExtend<
    Layer.Layer<Testing.MemoryHost>
  >();
});

class Token extends Context.Service<Token, { readonly value: string }>()("PublicTypes/Token") {}

test("send gets a SendContext and may require Scope, which mutate does not", () => {
  expectTypeOf<Sync.SendContext>().toEqualTypeOf<{
    readonly txid: string;
    readonly attempt: number;
  }>();

  const scoped = Sync.mutation({
    name: "scoped",
    error: Schema.Never,
    optimistic: () => {},
    send: (_args, context) =>
      Effect.gen(function* () {
        expectTypeOf(context).toEqualTypeOf<Sync.SendContext>();
        yield* Scope.Scope;
        yield* Token;
      }),
    retry: { while: () => true, schedule: Schedule.recurs(1) },
    confirmTimeout: Duration.infinity,
  });

  expectTypeOf(() => engine.mutate(scoped, {})).returns.toEqualTypeOf<
    Effect.Effect<void, Sync.MutateError, Token>
  >();
});

test("a send that requires only Scope gives a mutation and mutate that require nothing", () => {
  const scopeOnly = Sync.mutation({
    name: "scopeOnly",
    error: Schema.Never,
    optimistic: () => {},
    send: () => Effect.asVoid(Scope.Scope),
  });

  expectTypeOf(scopeOnly).toExtend<Sync.Mutation<NoArgs>>();
  // `R` is never: a mutation that requires a service does not extend it.
  expectTypeOf<Sync.Mutation<NoArgs, never, Token>>().not.toExtend<Sync.Mutation<NoArgs>>();
  expectTypeOf(() => engine.mutate(scopeOnly, {})).returns.toEqualTypeOf<
    Effect.Effect<void, Sync.MutateError>
  >();
});

test("retry.send takes a SendRetry, and a bare Schedule no longer compiles", () => {
  expectTypeOf<NonNullable<Sync.Options["retry"]>["send"]>().toEqualTypeOf<
    Sync.SendRetry | undefined
  >();

  expectTypeOf<Sync.SendRetry>().toEqualTypeOf<{
    readonly while?: Predicate.Predicate<unknown>;
    readonly schedule?: Schedule.Schedule<unknown>;
  }>();

  const retry: NonNullable<Sync.Options["retry"]> = {
    // @ts-expect-error `retry.send` is `{ while, schedule }`. Wrap a bare Schedule as `{ schedule }`.
    send: Schedule.recurs(1),
  };

  expectTypeOf(retry).toBeObject();
});

test("Live.Mutation takes retry and confirmTimeout, fails with MutationUnconfirmed, and lets send use Scope", () => {
  class Save extends Live.Mutation<Save>()("PublicTypes/Save", {
    args: { id: Schema.String },
    error: Schema.Never,
    retry: { while: () => true },
    confirmTimeout: "10 seconds",
    optimistic: () => {},
  }) {}

  type Errors = (typeof Save)["error"]["Type"];

  expectTypeOf<Errors>().toEqualTypeOf<Sync.MutateError>();

  const layer = Save.toLayer(() =>
    Effect.gen(function* () {
      yield* Scope.Scope;
      yield* Token;
    }),
  );

  expectTypeOf(layer).toEqualTypeOf<Layer.Layer<Save, never, Sync.Engine | Token>>();

  const scopeOnly = Save.toLayer(() => Effect.asVoid(Scope.Scope));

  expectTypeOf(scopeOnly).toEqualTypeOf<Layer.Layer<Save, never, Sync.Engine>>();

  const scopeOnlyEffect = Save.toLayer(Effect.succeed(() => Effect.asVoid(Scope.Scope)));

  expectTypeOf(scopeOnlyEffect).toEqualTypeOf<Layer.Layer<Save, never, Sync.Engine>>();
});
