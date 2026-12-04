/*
 * The parameter codecs are an open, author-declared record, so this module
 * bridges between that record and the decoded parameter set in two places:
 * `decodeParams` builds the bag one decoded value per codec key, and `buildId`
 * reads one already-decoded value back through its own codec. Both bridges carry
 * a stated invariant at the assertion site.
 */
/* oxlint-disable anti-slop/no-unsafe-dictionary-type, anti-slop/no-known-value-widening, anti-slop/require-safety-comment-for-type-assertion, typescript/no-unsafe-type-assertion, anti-slop/no-unknown-parameters, anti-slop/no-unknown-returns -- This module is the checked boundary between an author's codec record and the decoded parameter set; every widening below is guarded by the invariant in its own comment. */
import { Array, Data, Option, Record as EffectRecord, Schema } from "effect";
import { StreamId } from "../schema/index.ts";
import { InvalidStreamParams } from "../fault.ts";
import { throwInvalidStreamParams } from "../internal/stream-params.ts";
import * as StreamAddress from "./address.ts";
import * as DurableState from "./durable-state.ts";
import { compileSegments, isCanonicalIdSegment, type Segment } from "./route-internal.ts";

/**
 * Inert id stream. Constructing a route acquires no service and no resource.
 *
 * A route owns one id grammar and the address constructor for its addresses. A stream
 * binds the route to a storage graph, and `Placement.byRoute` picks the Durable
 * Object that owns it.
 */
export interface StreamRoute<
  RouteParams,
  A,
  RD = never,
  RE = never,
  Template extends string = string,
> {
  readonly _tag: "StreamRoute";
  /** Relative template, for example `journal/:user`. Empty for a custom route. */
  readonly template: Template;
  readonly paramSchema?: PathSchema<RouteParams>;
  /** The router-facing contract. True when this route owns the id. */
  readonly match: (id: string) => boolean;
  /** The primitive. `None` when the id does not match or a parameter fails to decode. */
  readonly parse: (id: string) => Option.Option<RouteParams>;
  /**
   * Build the address. `parse(address(params).id)` must be `Some(params)`. Throws a `RangeError`
   * when a param value cannot form an id; its `cause` is an `InvalidStreamParams`.
   */
  readonly address: (params: RouteParams) => StreamAddress.StreamAddress<A, RD, RE>;
}

/** The stream codecs exposed to HTTP path decoding. */
export type PathSchema<P> = Schema.Codec<P, Readonly<Record<string, string | undefined>>>;

type WithPathSchema<P> = { readonly paramSchema: PathSchema<P> };

/** The codec record a State route was declared with, one codec per template parameter. */
type WithParamCodecs<Codecs extends ParamCodecs> = { readonly paramCodecs: Codecs };

/** The route constructor. It owns the `StreamRoute` tag of every route. */
const Route = Data.TaggedClass("StreamRoute");

function pathSchema<C extends ParamCodecs>(codecs: C): PathSchema<Params<C>> {
  // SAFETY: Struct decodes exactly the codec record keys into Params<C>; each encoded field is a string.
  return Schema.Struct(codecs) as PathSchema<Params<C>>;
}

/** A route whose address refs retain their declared State collections. */
export type StateRoute<
  P,
  C extends DurableState.Collections,
  Template extends string = string,
> = Omit<
  StreamRoute<
    P,
    DurableState.CollectionsEvent<C>,
    DurableState.CollectionsDecodingServices<C>,
    DurableState.CollectionsEncodingServices<C>,
    Template
  >,
  "address"
> & {
  readonly collections: C;
  readonly address: (params: P) => StreamAddress.StateAddress<C>;
};

/** The route predicate used by stream validation and HTTP dispatch. */
export interface Matcher {
  readonly match: (id: string) => boolean;
}

/** One codec per template parameter. Decoding runs from a string with no services. */
export type ParamCodecs = Readonly<Record<string, Schema.Codec<unknown, string>>>;

export type Params<Codecs extends ParamCodecs> = {
  readonly [Name in keyof Codecs]: Codecs[Name]["Type"];
};

type TemplateNames<Template extends string> =
  Template extends `${string}:${infer Name}/${infer Rest}`
    ? Name | TemplateNames<Rest>
    : Template extends `${string}:${infer Name}`
      ? Name
      : never;

/** The compile error for a template parameter without a codec: the message names it. */
type MissingCodecs<Names extends PropertyKey> = {
  readonly [Name in Names]: "Add a codec for this template parameter to `params`";
};

/** The compile error for a codec that names no template parameter: the message names it. */
type ExtraCodecs<Names extends PropertyKey> = {
  readonly [Name in Names]: "This codec names no `:name` in the template";
};

/**
 * The compile error for a template whose type is the widened `string`. The parameter
 * check, the params of `address` and the shape of the service all read the template type, so
 * a template must be a string literal. A template literal with a `${number}` or `${string}`
 * hole is accepted: the names in its literal parts are checked at compile time, and a
 * hole whose value adds a `:name` throws a `RangeError` when the route is built.
 */
export type LiteralTemplate<Template extends string> = string extends Template
  ? "The template must be a string literal: write it inline, or declare it `as const`"
  : unknown;

/**
 * Every `:name` must have a codec, and every codec must appear in the template. A mismatch
 * resolves to a record whose keys are the wrong names and whose values say what to fix.
 */
export type ExactTemplateParams<
  Template extends string,
  Codecs extends ParamCodecs,
> = string extends Template
  ? unknown
  : [Exclude<TemplateNames<Template>, keyof Codecs>] extends [never]
    ? [Exclude<keyof Codecs, TemplateNames<Template>>] extends [never]
      ? unknown
      : ExtraCodecs<Exclude<keyof Codecs, TemplateNames<Template>>>
    : MissingCodecs<Exclude<TemplateNames<Template>, keyof Codecs>>;

/**
 * True when the template is known and names no parameter: a singleton stream. A custom
 * route is never a singleton. The template constructors reject a widened `string`
 * template, so the `false` branch for `string` only covers a cast or a custom route.
 */
export type IsSingleton<Template extends string> = string extends Template
  ? false
  : [TemplateNames<Template>] extends [never]
    ? true
    : false;

/**
 * The `params` option of a template route. It is optional for a singleton template and
 * required when the template names a parameter. `params: {}` stays legal on a singleton.
 */
export type ParamsOption<Template extends string, Codecs extends ParamCodecs> =
  IsSingleton<Template> extends true
    ? { readonly params?: Codecs & ExactTemplateParams<Template, Codecs> }
    : { readonly params: Codecs & ExactTemplateParams<Template, Codecs> };

function decodeParams<Codecs extends ParamCodecs>(
  codecs: Codecs,
  raw: Readonly<Record<string, string>>,
): Option.Option<Params<Codecs>> {
  const decoded: Record<string, unknown> = {};

  for (const name of EffectRecord.keys(codecs)) {
    const value = raw[name];
    const codec = codecs[name];

    if (value === undefined || codec === undefined) return Option.none();
    // A parameter codec decodes from a string with no services, so this call is
    // synchronous, pure and total.
    const result = Schema.decodeOption(codec)(value);

    if (Option.isNone(result)) return Option.none();
    decoded[name] = result.value;
  }

  // The loop above visits exactly the keys of `Codecs` and writes each decoded
  // value under its own name, so the bag has the shape of `Params<Codecs>`.
  return Option.some(decoded as Params<Codecs>);
}

function matchTemplate<Codecs extends ParamCodecs>(
  segments: ReadonlyArray<Segment>,
  codecs: Codecs,
  id: string,
): Option.Option<Params<Codecs>> {
  const actual = id.split("/");

  if (actual.length !== segments.length) return Option.none();
  const raw: Record<string, string> = {};

  for (const [index, segment] of segments.entries()) {
    const value = actual[index];

    if (value === undefined) return Option.none();

    if (segment.kind === "literal") {
      if (value !== segment.value) return Option.none();
      continue;
    }

    if (!isCanonicalIdSegment(value)) return Option.none();
    raw[segment.name] = value;
  }

  return decodeParams(codecs, raw);
}

function buildId<Codecs extends ParamCodecs>(
  template: string,
  segments: ReadonlyArray<Segment>,
  codecs: Codecs,
  params: Params<Codecs>,
): StreamId {
  const record: Readonly<Record<string, unknown>> = params;

  const built = Array.map(segments, (segment) => {
    if (segment.kind === "literal") return segment.value;
    const codec = codecs[segment.name];
    const value = record[segment.name];

    const invalid = (message: string) =>
      throwInvalidStreamParams(
        new InvalidStreamParams({ stream: template, parameter: segment.name, message }),
      );

    if (codec === undefined || value === undefined)
      return invalid(`stream route ${template} has no value for parameter: ${segment.name}`);
    // The parameter bag stores each entry as `Codecs[Name]["Type"]`, so this
    // value is exactly the decoded type that this parameter's codec encodes.
    const text = Option.getOrUndefined(Schema.encodeOption(codec)(value));

    if (text === undefined)
      return invalid(
        `stream route ${template} parameter ${segment.name} cannot encode to an id segment`,
      );

    if (!isCanonicalIdSegment(text))
      return invalid(
        `stream route ${template} parameter ${segment.name} is not a canonical id segment: ${text}`,
      );

    return text;
  });

  return StreamId.make(Array.join(built, "/"));
}

/**
 * The codec record and the template must name the same parameters. The type
 * check covers the common case; this backstop covers a widened template.
 */
function checkTemplateParams(
  template: string,
  names: ReadonlyArray<string>,
  codecs: ParamCodecs,
): void {
  for (const name of names)
    if (codecs[name] === undefined)
      throw new RangeError(`stream route ${template} has no codec for parameter: ${name}`);

  for (const name of EffectRecord.keys(codecs))
    if (!names.includes(name))
      throw new RangeError(`stream route codec is absent from the template: ${name}`);
}

/** The options of `bytes`. A singleton template needs no options, so the argument is optional. */
export type BytesOptions<Template extends string, Codecs extends ParamCodecs> =
  IsSingleton<Template> extends true
    ? [options?: ParamsOption<Template, Codecs> & { readonly contentType?: string }]
    : [options: ParamsOption<Template, Codecs> & { readonly contentType?: string }];

/**
 * The codec record of a route. A singleton template may omit `params`, which is then the
 * empty record. `checkTemplateParams` still rejects a missing codec at run time.
 */
function codecsOf<Codecs extends ParamCodecs>(params: Codecs | undefined): Codecs {
  // An omitted record is the empty record. The type allows it only for a singleton
  // template, so `Codecs` is `{}` there.
  return params ?? ({} as Codecs);
}

export function json<
  const Template extends string,
  Codecs extends ParamCodecs = {},
  A = never,
  I = never,
  RD = never,
  RE = never,
>(
  template: Template & LiteralTemplate<Template>,
  options: ParamsOption<Template, Codecs> & {
    readonly schema: Schema.Codec<A, I, RD, RE>;
  },
): StreamRoute<Params<Codecs>, A, RD, RE, Template> & WithPathSchema<Params<Codecs>> {
  const { segments, names } = compileSegments(template);
  const codecs = codecsOf<Codecs>(options.params);
  checkTemplateParams(template, names, codecs);

  return new Route<
    Omit<StreamRoute<Params<Codecs>, A, RD, RE, Template> & WithPathSchema<Params<Codecs>>, "_tag">
  >({
    template,
    paramSchema: pathSchema(codecs),
    match: (id) => Option.isSome(matchTemplate(segments, codecs, id)),
    parse: (id) => matchTemplate(segments, codecs, id),
    address: (params) => StreamAddress.json(buildId(template, segments, codecs, params), options),
  });
}

export function state<
  const Template extends string,
  Codecs extends ParamCodecs = {},
  const C extends DurableState.Collections = {},
>(
  template: Template & LiteralTemplate<Template>,
  options: ParamsOption<Template, Codecs> & {
    readonly collections: C & DurableState.ValidCollections<C>;
    readonly strict?: boolean;
  },
): StateRoute<Params<Codecs>, C, Template> &
  WithPathSchema<Params<Codecs>> &
  WithParamCodecs<Codecs> {
  const { segments, names } = compileSegments(template);
  const codecs = codecsOf<Codecs>(options.params);
  checkTemplateParams(template, names, codecs);

  return new Route<
    Omit<
      StateRoute<Params<Codecs>, C, Template> &
        WithPathSchema<Params<Codecs>> &
        WithParamCodecs<Codecs>,
      "_tag"
    >
  >({
    template,
    paramSchema: pathSchema(codecs),
    paramCodecs: codecs,
    match: (id) => Option.isSome(matchTemplate(segments, codecs, id)),
    parse: (id) => matchTemplate(segments, codecs, id),
    collections: options.collections,
    address: (params) => StreamAddress.state(buildId(template, segments, codecs, params), options),
  });
}

export function bytes<const Template extends string, Codecs extends ParamCodecs = {}>(
  template: Template & LiteralTemplate<Template>,
  ...[options]: BytesOptions<Template, Codecs>
): StreamRoute<Params<Codecs>, Uint8Array, never, never, Template> &
  WithPathSchema<Params<Codecs>> {
  const { segments, names } = compileSegments(template);
  const codecs = codecsOf<Codecs>(options?.params);
  checkTemplateParams(template, names, codecs);

  return new Route<
    Omit<
      StreamRoute<Params<Codecs>, Uint8Array, never, never, Template> &
        WithPathSchema<Params<Codecs>>,
      "_tag"
    >
  >({
    template,
    paramSchema: pathSchema(codecs),
    match: (id) => Option.isSome(matchTemplate(segments, codecs, id)),
    parse: (id) => matchTemplate(segments, codecs, id),
    address: (params) =>
      StreamAddress.bytes(buildId(template, segments, codecs, params), {
        contentType: options?.contentType ?? "application/octet-stream",
      }),
  });
}

/** Escape hatch for a grammar a template cannot express, such as a regex stream. */
export function custom<RouteParams, A, RD, RE>(options: {
  readonly parse: (id: string) => Option.Option<RouteParams>;
  readonly address: (params: RouteParams) => StreamAddress.StreamAddress<A, RD, RE>;
}): StreamRoute<RouteParams, A, RD, RE> {
  return new Route<Omit<StreamRoute<RouteParams, A, RD, RE>, "_tag">>({
    template: "",
    match: (id) => Option.isSome(options.parse(id)),
    parse: options.parse,
    address: options.address,
  });
}
