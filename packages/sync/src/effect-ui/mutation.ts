import { InvalidStreamParams } from "@streamsy/core";
import { Command } from "effect/ui";
import { type Context, type Duration, Effect, Schema, type Layer, type Scope } from "effect";
import {
  MutationOutcomeUnknown,
  MutationUnconfirmed,
  SyncClosed,
  SyncStreamFault,
} from "../errors.ts";
import {
  Engine,
  mutation,
  type Answer,
  type Mutation as SyncMutation,
  type ArgCodecs,
  type Args,
  type SendContext,
  type SendRetry,
  type Tx,
} from "../sync.ts";
import { byReference } from "./errors.ts";

/** The errors of `engine.mutate` beside the refusal: `Sync.MutateError`. */
const MutateErrors = [
  SyncClosed,
  InvalidStreamParams,
  SyncStreamFault,
  MutationOutcomeUnknown,
  MutationUnconfirmed,
] as const;

type MutateErrors = typeof MutateErrors;

/** May require `Scope.Scope`: each attempt runs in its own scope. */
type Send<A, E, R> = (args: A, context: SendContext) => Effect.Effect<Answer, E, R>;

type MutationService<Self, Name extends string, A, E extends Schema.Top> = Omit<
  Command.Service<Self, Name, A, typeof Schema.Void, false, E>,
  "toLayer"
> &
  Context.ServiceClass<Self, Name, Command.Service.Implementation<A, void, false, E["Type"]>>;

/** `send` may require `Scope.Scope`. The engine gives each attempt its own scope. */
type ToLayer<Self, A> = <SE, R, LE = never, LR = never>(
  send: Send<A, SE, R | Scope.Scope> | Effect.Effect<Send<A, SE, R | Scope.Scope>, LE, LR>,
) => Layer.Layer<Self, LE, Engine | Exclude<R | LR, Scope.Scope>>;

/** The `{ mutation }` form: `toLayer()` uses the declaration's `send`, `toLayer(send)` replaces it. */
interface SharedToLayer<Self, A, R> extends ToLayer<Self, A> {
  (): Layer.Layer<Self, never, Engine | Exclude<R, Scope.Scope>>;
}

/**
 * A `Sync.mutation` value, which keeps its argument codecs and its refusal schema. Its `args` is
 * `ArgCodecs & C`. Naming `ArgCodecs` here infers `C` without the index signature.
 */
type SharedMutation<C extends ArgCodecs, E extends Schema.Top, R> = SyncMutation<
  Args<C>,
  E["Type"],
  R
> & {
  readonly args?: ArgCodecs & C;
  readonly error: E;
};

/** The Command service of a `Live.Mutation`, and a layer that runs a `Sync.Mutation` for it. */
const service =
  <Self>() =>
  <
    const Name extends string,
    const In extends ArgCodecs,
    C extends ArgCodecs,
    E extends Schema.Top,
  >(
    name: Name,
    args: In,
    refusal: E,
  ) => {
    const error = Schema.Union([refusal, ...MutateErrors]);
    const base = Command.Service<Self>()(name, { args, success: Schema.Void, error });
    const commandLayer = base.toLayer.bind(base);
    const isRefusal = Schema.is(refusal);

    const serve = <R, LE, LR>(build: Effect.Effect<SyncMutation<Args<C>, E["Type"], R>, LE, LR>) =>
      commandLayer(
        Effect.gen(function* () {
          const engine = yield* Engine;
          const context = yield* Effect.context<R>();
          const definition = yield* build;

          return (input: Command.ArgsOf<In>) =>
            // SAFETY: The Command and Sync definitions use the same decoded fields.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            engine.mutate(definition, input as Args<C>).pipe(
              Effect.provideContext(context),
              // A refusal passes through. The engine's own errors compare by reference.
              Effect.mapError((cause) => (isRefusal(cause) ? cause : byReference(cause))),
            );
        }),
      );

    return { base, serve };
  };

// oxlint-disable-next-line typescript/no-generated-empty-object-type -- The fields of a Command without arguments.
type NoArgs = Record<never, never>;

const noArgs: NoArgs = {};

const sendOf = <S, LE, LR>(send: S | Effect.Effect<S, LE, LR>): Effect.Effect<S, LE, LR> =>
  Effect.isEffect(send) ? send : Effect.succeed(send);

type InlineOptions<C extends ArgCodecs, E extends Schema.Top> = {
  readonly args: C;
  readonly error: E;
  readonly optimistic: (tx: Tx, args: Command.ArgsOf<NoInfer<C>>) => void;
  /** Which `send` errors to retry. Default: `retry.send` of the layer. */
  readonly retry?: SendRetry;
  /** Default: `confirmTimeout` of the layer. */
  readonly confirmTimeout?: Duration.Input;
};

export const Mutation = <Self>() => {
  /** Declare the mutation inline. `toLayer(send)` supplies its `send`. */
  function define<const Name extends string, const C extends ArgCodecs, E extends Schema.Top>(
    name: Name,
    options: InlineOptions<C, E>,
  ): MutationService<Self, Name, Command.ArgsOf<C>, Schema.Union<readonly [E, ...MutateErrors]>> & {
    readonly toLayer: ToLayer<Self, Command.ArgsOf<C>>;
  };
  /**
   * Wrap a `Sync.mutation` value. Headless code can pass the same value to `Sync.Engine`. A
   * declaration without `args` gives a Command with no arguments.
   */
  function define<const Name extends string, const C extends ArgCodecs, E extends Schema.Top, R>(
    name: Name,
    options: { readonly mutation: SharedMutation<C, E, R> },
  ): MutationService<Self, Name, Command.ArgsOf<C>, Schema.Union<readonly [E, ...MutateErrors]>> & {
    readonly toLayer: SharedToLayer<Self, Args<C>, R>;
  };
  function define<const Name extends string, const C extends ArgCodecs, E extends Schema.Top, R>(
    name: Name,
    options: InlineOptions<C, E> | { readonly mutation: SharedMutation<C, E, R> },
  ) {
    if ("mutation" in options) {
      const declared = options.mutation;
      // A declaration without `args` gives a Command with no arguments.
      const args: C | NoArgs = declared.args ?? noArgs;

      const { base, serve } = service<Self>()<Name, C | NoArgs, C, E>(name, args, declared.error);

      function toLayer<SE, SR, LE, LR>(
        send?:
          | Send<Args<C>, SE, SR | Scope.Scope>
          | Effect.Effect<Send<Args<C>, SE, SR | Scope.Scope>, LE, LR>,
      ) {
        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- `bind` erases the generics of `toLayer`. The overloads of `define` declare the exact requirements.
        if (send === undefined) return serve(Effect.succeed(declared));

        // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- `bind` erases the generics of `toLayer`. The overloads of `define` declare the exact requirements.
        return serve(
          Effect.map(sendOf(send), (run) => mutation<C, E, SR>({ ...declared, send: run })),
        );
      }

      return Object.assign(base, { toLayer });
    }

    const { base, serve } = service<Self>()<Name, C, C, E>(name, options.args, options.error);

    const toLayer = <SE, SR, LE, LR>(
      send:
        | Send<Command.ArgsOf<C>, SE, SR | Scope.Scope>
        | Effect.Effect<Send<Command.ArgsOf<C>, SE, SR | Scope.Scope>, LE, LR>,
    ) =>
      // oxlint-disable-next-line effecttsgo/any-unknown-in-error-context -- `bind` erases the generics of `toLayer`. The overloads of `define` declare the exact requirements.
      serve(
        Effect.map(sendOf(send), (run) =>
          mutation<C, E, SR>({
            name,
            args: options.args,
            error: options.error,
            retry: options.retry,
            confirmTimeout: options.confirmTimeout,
            // SAFETY: Both definitions use decoded fields of the same command argument struct.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            optimistic: (tx, args) => options.optimistic(tx, args as Command.ArgsOf<C>),
            // SAFETY: The send callback also receives that decoded argument struct.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            send: (args, sendContext) => run(args as Command.ArgsOf<C>, sendContext),
          }),
        ),
      );

    return Object.assign(base, { toLayer });
  }

  return define;
};
