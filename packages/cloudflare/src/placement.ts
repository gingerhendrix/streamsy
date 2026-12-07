import { Option } from "effect";

/**
 * Names the object that owns a stream path. `kind` tells which constructor made it, so a tool
 * can read a placement without calling it. `name` is what the router calls.
 */
export type Placement =
  /** From `Placement.byStream()`: the stream path is the object name. */
  | { readonly kind: "stream"; readonly name: (streamPath: string) => string }
  /** From `Placement.byKey(key)`: a custom key function names the object. */
  | { readonly kind: "key"; readonly name: (streamPath: string) => string }
  /** From `Placement.byRoute(rules)`, with the rules in the order they were passed. */
  | {
      readonly kind: "route";
      readonly name: (streamPath: string) => string;
      readonly rules: ReadonlyArray<PlacementRule>;
    };

/**
 * The parse side of a stream, which is all a placement rule reads to route. A stream class also
 * carries its identity, which a tool reads to tell the rules apart.
 */
interface Parser<Params> {
  /** The stream class key, such as `@streamsy/core/Stream/Notes`. */
  readonly key?: string;
  /** The route template, such as `notes/:user`. Empty for a custom route. */
  readonly template?: string;
  parse(id: string): Option.Option<Params>;
}

/**
 * One rule in a stream placement: a stream and the object name its
 * addresses belong to.
 *
 * The owner takes the same parameters its own stream decodes, so the object name
 * and the storage routing agree by construction. `owner` uses method syntax on
 * purpose: it gives the parameter its contextually typed shape at the call site
 * and keeps the rule assignable to the erased table.
 */
interface OwnerRule<Params> {
  readonly stream: Parser<Params>;
  /** Names the object that owns every stream matching `stream`. */
  owner(params: Params): string;
}

/**
 * A rule after its parameter type is erased. `byRoute` reads each rule only
 * through that rule's own `parse`, so the erased parameter is never observed.
 */
export interface PlacementRule {
  readonly stream: Parser<unknown>;
  owner(params: never): string;
}

export const Placement = {
  /**
   * Declare one placement rule with its stream's parameters in scope.
   *
   * The helper exists so the owner parameter is typed and checked. A rule passed
   * to `Placement.byRoute` without it would see the erased parameter set instead.
   */
  rule: <Params>(spec: OwnerRule<Params>): PlacementRule => spec,
  byStream: (): Placement => ({ kind: "stream", name: (streamPath) => streamPath }),
  byKey: (key: (streamPath: string) => string): Placement => ({ kind: "key", name: key }),
  /**
   * The first matching rule names the object.
   *
   * A path that no rule matches yields `""`, which the router turns into
   * `400 Invalid placement key`. An owner that throws is a `500`. A rule whose
   * stream cannot decode a segment does not own that path, so the table falls
   * through to the next rule.
   */
  byRoute: (rules: ReadonlyArray<PlacementRule>): Placement => ({
    kind: "route",
    rules,
    name: (streamPath) => {
      for (const entry of rules) {
        const params = entry.stream.parse(streamPath);

        if (Option.isNone(params)) continue;

        // SAFETY: `entry.stream.parse` decoded this value through the same
        // stream whose owner reads it, so the parameter set is the one the
        // owner was declared with.
        // oxlint-disable-next-line anti-slop/require-safety-comment-for-type-assertion, typescript/no-unsafe-type-assertion -- The invariant is stated in the comment above.
        return entry.owner(params.value as never);
      }

      return "";
    },
  }),
} as const;
