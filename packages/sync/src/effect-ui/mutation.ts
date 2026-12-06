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
  Context.ServiceClass<Self, Name, Command.Service.Implementation<A, void, false, E["Type"]>> & {
    /** `send` may require `Scope.Scope`. The engine gives each attempt its own scope. */
    readonly toLayer: <SE, R, LE = never, LR = never>(
      send: Send<A, SE, R | Scope.Scope> | Effect.Effect<Send<A, SE, R | Scope.Scope>, LE, LR>,
    ) => Layer.Layer<Self, LE, Engine | R | Exclude<LR, Scope.Scope>>;
  };

export const Mutation =
  <Self>() =>
  <const Name extends string, const C extends ArgCodecs, E extends Schema.Top>(
    name: Name,
    options: {
      readonly args: C;
      readonly error: E;
      readonly optimistic: (tx: Tx, args: Command.ArgsOf<NoInfer<C>>) => void;
      /** Which `send` errors to retry. Default: `retry.send` of the layer. */
      readonly retry?: SendRetry;
      /** Default: `confirmTimeout` of the layer. */
      readonly confirmTimeout?: Duration.Input;
    },
  ): MutationService<
    Self,
    Name,
    Command.ArgsOf<C>,
    Schema.Union<readonly [E, ...MutateErrors]>
  > => {
    type A = Command.ArgsOf<C>;

    const error = Schema.Union([options.error, ...MutateErrors]);
    const base = Command.Service<Self>()(name, { args: options.args, success: Schema.Void, error });
    const commandLayer = base.toLayer.bind(base);
    const isRefusal = Schema.is(options.error);

    const toLayer = <SE, R, LE, LR>(
      send: Send<A, SE, R | Scope.Scope> | Effect.Effect<Send<A, SE, R | Scope.Scope>, LE, LR>,
    ) =>
      commandLayer(
        Effect.gen(function* () {
          const engine = yield* Engine;
          const context = yield* Effect.context<R>();
          const run = Effect.isEffect(send) ? yield* send : send;

          const definition = mutation<C, E, R>({
            name,
            args: options.args,
            error: options.error,
            retry: options.retry,
            confirmTimeout: options.confirmTimeout,
            // SAFETY: Both definitions use decoded fields of the same command argument struct.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            optimistic: (tx, args) => options.optimistic(tx, args as A),
            // SAFETY: The send callback also receives that decoded argument struct.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            send: (args, sendContext) => run(args as A, sendContext),
          });

          return (args: A) =>
            // SAFETY: The Command and Sync definitions use the same decoded fields.
            // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- Effect UI's generic args type is conditional.
            engine.mutate(definition, args as Args<C>).pipe(
              Effect.provideContext(context),
              // A refusal passes through. The engine's own errors compare by reference.
              Effect.mapError((cause) => (isRefusal(cause) ? cause : byReference(cause))),
            );
        }),
      );

    return Object.assign(base, { toLayer });
  };
