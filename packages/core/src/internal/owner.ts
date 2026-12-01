/* oxlint-disable anti-slop/no-object-parameters -- Commit tokens are opaque object identities, not external records to parse. */
import { Context, Data, Effect, Predicate } from "effect";
import type { OwnerId } from "../storage/owner.ts";

/** Private bridge: a stream guard dies with this sentinel; the atomic runner translates it. */
const ForeignOwnerType = Symbol.for("@streamsy/core/internal/ForeignOwner");

export class ForeignOwner extends Data.TaggedError("ForeignOwner")<{ readonly message: string }> {
  readonly [ForeignOwnerType] = true;
  constructor(
    readonly stream: string,
    knownOwner: boolean,
  ) {
    super({
      message: knownOwner
        ? `Stream write to ${stream} does not share the checkpoint owner`
        : `Cannot establish a storage owner for ${stream}; its protocol wires have no StorageOwner`,
    });
  }
}

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- This predicate narrows an unknown runtime defect at the package boundary.
export const isForeignOwner = (value: unknown): value is ForeignOwner =>
  Predicate.hasProperty(value, ForeignOwnerType) && value[ForeignOwnerType] === true;

export const CurrentOwner = Context.Reference<OwnerId | undefined>(
  "@streamsy/core/internal/CurrentOwner",
  { defaultValue: () => undefined },
);

export const checkWriteOwner = (owner: OwnerId, id: string, knownOwner: boolean) =>
  Effect.flatMap(CurrentOwner, (expected) =>
    expected === undefined || expected === owner
      ? Effect.void
      : Effect.die(new ForeignOwner(id, knownOwner)),
  );
