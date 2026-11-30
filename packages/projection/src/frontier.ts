/**
 * The `frontier` option: one row builder, two destinations.
 *
 * Each unit publishes one `Streamsy.Frontier` row for each input that moved or
 * closed, plus the frontier rows its State inputs carry. `frontier: true` appends
 * the rows to each fixed State output that declares a frontier collection.
 * `frontier: X` writes them to the frontier stream `X` as part of the unit.
 */
import { Array, Option, Predicate, Record, Schema } from "effect";
import { compare, Streamsy } from "@streamsy/core";
import type { StreamRoute } from "@streamsy/core/protocol";
import type { InputMap, Slices } from "./batch.ts";
import { Accumulated, Emitted, type Commit } from "./commit.ts";
import type { Result } from "./commit/internal.ts";
import { supportsFrontier } from "./commit/range.ts";
import type { RoutedMap } from "./outputs.ts";
import {
  generationBinding,
  isPerGeneration,
  validateGenerationParam,
  type PerGeneration,
} from "./per-generation.ts";
import type { Range, Unit } from "./unit.ts";
import type { FrontierStream } from "./frontier-projection.ts";

/** Private output name of a frontier stream. Stable across producer retries, so keep the old name. */
export const acceptedKey = "@streamsy/accepted";

/** A frontier stream: a `Streamsy.frontierStream` class, or `Projection.perGeneration` of one. */
export type FrontierOutput = FrontierStream | PerGeneration<FrontierStream, string>;

export const FrontierOutputs = Symbol.for("@streamsy/projection/internal/FrontierOutputs");

export interface FrontierBindings {
  readonly inputs: InputMap;
  readonly [FrontierOutputs]?: ReadonlyMap<string, string>;
}

export const frontierOutputs = (binding: FrontierBindings) => binding[FrontierOutputs];

/**
 * Collections of an input that is read as raw JSON text, such as the State stream of a
 * `StateTable`. Its frontier rows are forwarded like those of a decoded State input.
 */
export const RawCollections = Symbol.for("@streamsy/projection/internal/RawCollections");

/** @internal Shared with View.circuit. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Route metadata is checked structurally before it is used.
export const isFrontierCollection = (collection: unknown) =>
  Predicate.hasProperty(collection, "schema") &&
  collection.schema === Streamsy.Frontier &&
  Predicate.hasProperty(collection, "key") &&
  collection.key === "stream";

// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Route metadata is checked structurally before it is used.
const namesOf = (collections: unknown) =>
  Predicate.isObject(collections)
    ? Array.filter(Record.keys(collections), (name) => isFrontierCollection(collections[name]))
    : [];

const frontierCollections = (value: RoutedMap[string]) =>
  Predicate.hasProperty(value, "collections") ? namesOf(value.collections) : [];

const rawCollections = (value: RoutedMap[string]) =>
  Predicate.hasProperty(value, RawCollections) ? namesOf(value[RawCollections]) : [];

const validateCollections = (outputs: RoutedMap) => {
  const collections = new Map<string, string>();

  for (const [name, output] of Record.toEntries(outputs)) {
    const generation = isPerGeneration(output) ? generationBinding(output) : undefined;

    if (generation?.routeBy !== undefined)
      throw new RangeError("frontier does not support routed outputs");

    const [collection, duplicate] = frontierCollections(generation?.route ?? output);

    if (duplicate !== undefined)
      throw new RangeError(`frontier output ${name} declares more than one frontier collection`);

    if (collection !== undefined) collections.set(name, collection);
  }

  if (collections.size === 0)
    throw new RangeError("frontier requires a fixed State output with a frontier collection");

  return collections;
};

const validateStream = (
  output: FrontierOutput,
  params: StreamRoute.ParamCodecs,
  inputTemplates: ReadonlyArray<string>,
  outputNames: ReadonlyArray<string>,
) => {
  validateGenerationParam(output, params);

  const {
    route: stream,
    param,
    routeBy,
  } = isPerGeneration(output)
    ? generationBinding(output)
    : { route: output, param: undefined, routeBy: undefined };

  if (routeBy !== undefined) throw new RangeError("frontier does not support routed outputs");

  // Any State declaration whose `stream` collection is a frontier collection is a frontier stream.
  if (!isFrontierCollection(stream.collections.stream))
    throw new RangeError("frontier requires a frontier stream declaration");

  for (const name of Record.keys(stream.paramCodecs)) {
    if (name !== param && !Record.has(params, name))
      throw new RangeError(`frontier parameter ${name} must be a projection parameter`);
  }

  for (const template of inputTemplates) {
    if (template === stream.template)
      throw new RangeError("A frontier stream may not name an input stream");
  }

  if (Array.contains(outputNames, acceptedKey))
    throw new RangeError(`Output name ${acceptedKey} is reserved for the frontier stream`);
};

export interface FrontierContext {
  readonly commit: Pick<Commit<never>, "name">;
  readonly params: StreamRoute.ParamCodecs;
  readonly outputs?: RoutedMap | undefined;
  readonly inputTemplates?: ReadonlyArray<string> | undefined;
}

/**
 * Check the `frontier` option of a declaration. For `true`, answer the frontier collection
 * of each output that gets the rows. A frontier stream answers `undefined`.
 *
 * @internal Shared with View.circuit.
 */
export const validateFrontier = (
  frontier: true | FrontierOutput | undefined,
  context: FrontierContext,
): ReadonlyMap<string, string> | undefined => {
  if (frontier === undefined) return undefined;

  // Both destinations use the Commit's output batches.
  if (!supportsFrontier(context.commit))
    throw new RangeError("frontier requires Commit.transaction or Commit.producer");

  const outputs = context.outputs ?? {};

  if (frontier === true) return validateCollections(outputs);

  validateStream(frontier, context.params, context.inputTemplates ?? [], Record.keys(outputs));

  return undefined;
};

/** @internal Reject the removed `accepted` option, passed from JavaScript or unchecked TypeScript. */
// oxlint-disable-next-line anti-slop/no-object-parameters -- The guard inspects an extra property on differently typed constructor arguments.
export const rejectAccepted = (id: string, definition: object): void => {
  if ("accepted" in definition && definition.accepted !== undefined)
    throw new RangeError(`Projection ${id}: accepted was removed. Use frontier: in its place.`);
};

/**
 * The row of one input range, or undefined. An input that did not move gives no row,
 * except once at its terminal close. A gone input gives no row.
 */
export const inputFrontier = (
  stream: string,
  range: Range,
  closedBefore: boolean,
): Streamsy.Frontier | undefined => {
  if (range.gone === true) return undefined;

  const closed = range.closed === true;

  if (compare(range.nextOffset, range.from) <= 0 && (!closed || closedBefore)) return undefined;

  return closed
    ? { stream, offset: range.nextOffset, closed: true }
    : { stream, offset: range.nextOffset };
};

/** An upsert of a frontier row, in any collection. The caller checks the collection name. */
const FrontierUpsert = Schema.Struct({
  type: Schema.String,
  value: Streamsy.Frontier,
  headers: Schema.Struct({ operation: Schema.Literal("upsert") }),
});

const isFrontierUpsert = Schema.is(FrontierUpsert);

const decodeRawUpsert = Schema.decodeUnknownOption(Schema.fromJsonString(FrontierUpsert));

/** The frontier upsert in one input item, decoded or stored JSON text. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Input items are checked against FrontierUpsert before use.
const frontierUpsert = (item: unknown, raw: boolean): typeof FrontierUpsert.Type | undefined => {
  if (!raw) return isFrontierUpsert(item) ? item : undefined;

  return Predicate.isString(item) ? Option.getOrUndefined(decodeRawUpsert(item)) : undefined;
};

/**
 * The frontier rows of one unit, for either destination: the rows its State inputs carry,
 * then one row for each input that moved or closed. `closed` holds the inputs whose close an
 * earlier unit recorded.
 *
 * @internal Shared with View.circuit.
 */
export const unitFrontiers = (
  inputs: InputMap,
  unit: Pick<Unit, "ranges">,
  batch: Slices<InputMap>,
  closed: Readonly<Record<string, boolean>> = {},
): ReadonlyArray<Streamsy.Frontier> => {
  const rows = new Map<string, Streamsy.Frontier>();

  for (const [name, slice] of Record.toEntries(batch)) {
    const input = inputs[name];

    if (input === undefined) continue;
    const decoded = frontierCollections(input);
    const raw = decoded.length === 0 ? rawCollections(input) : [];
    const types = decoded.length === 0 ? raw : decoded;

    if (types.length === 0) continue;

    for (const value of slice.items) {
      const item = frontierUpsert(value, raw.length > 0);

      if (item === undefined || !Array.contains(types, item.type)) continue;
      const row = item.value;
      const previous = rows.get(row.stream);

      if (previous === undefined || compare(row.offset, previous.offset) > 0)
        rows.set(row.stream, row);
    }
  }

  for (const [name, range] of Record.toEntries(unit.ranges)) {
    const input = inputs[name];

    if (input === undefined) continue;
    const row = inputFrontier(input.id, range, closed[name] === true);

    if (row === undefined) continue;
    const previous = rows.get(row.stream);
    // Keep direct inputs after forwarded sources, including a source that appears in both.
    rows.delete(row.stream);
    rows.set(
      row.stream,
      previous !== undefined && compare(previous.offset, row.offset) > 0 ? previous : row,
    );
  }

  return Array.fromIterable(rows.values());
};

/** `frontier: true`: append the rows to the buffers before the Commit writes any output. */
export const frontierResult = (
  result: Result,
  collections: ReadonlyMap<string, string>,
  rows: ReadonlyArray<Streamsy.Frontier>,
): Result => {
  if (result === undefined || !("outputs" in result)) return result;

  if (rows.length === 0) return result;

  const outputs = { ...result.outputs };

  for (const [name, type] of collections) {
    const output = outputs[name];

    if (output === undefined) continue;

    const items = Array.map(rows, (value) => ({
      type,
      key: value.stream,
      value,
      headers: { operation: "upsert" },
    }));

    outputs[name] = { address: output.address, items: [...output.items, ...items] };
  }

  return "encoded" in result
    ? Accumulated({ value: result.value, encoded: result.encoded, outputs })
    : Emitted({ outputs });
};

/** `frontier: X`: one more output batch for the frontier stream, added to every handler kind. */
export const frontierStreamResult = <R>(
  result: Result,
  address: Streamsy.Address<Streamsy.FrontierEvent, R>,
  rows: ReadonlyArray<Streamsy.Frontier>,
) => {
  const items: Streamsy.FrontierEvent[] = Array.map(rows, (value) => ({
    type: "stream" as const,
    key: value.stream,
    value,
    headers: { operation: "upsert" as const },
  }));

  const output = { address, items };

  const outputs =
    result !== undefined && "outputs" in result
      ? { ...result.outputs, [acceptedKey]: output }
      : { [acceptedKey]: output };

  if (result !== undefined && "encoded" in result)
    return Accumulated({ value: result.value, encoded: result.encoded, outputs });
  const emitted = Emitted({ outputs });

  return result !== undefined && "wakeAt" in result
    ? { ...emitted, wakeAt: result.wakeAt }
    : emitted;
};
