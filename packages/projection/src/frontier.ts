import { Array, Predicate, Record, Schema } from "effect";
import { Streamsy } from "@streamsy/core";
import type { InputMap, Slices } from "./batch.ts";
import { Accumulated, Emitted, type Commit } from "./commit.ts";
import type { Result } from "./commit/internal.ts";
import { supportsAccepted } from "./commit/range.ts";
import type { RoutedMap } from "./outputs.ts";
import { generationBinding, isPerGeneration } from "./per-generation.ts";
import type { Unit } from "./unit.ts";

export const FrontierOutputs = Symbol.for("@streamsy/projection/internal/FrontierOutputs");

export interface FrontierBindings {
  readonly inputs: InputMap;
  readonly [FrontierOutputs]?: ReadonlyMap<string, string>;
}

export const frontierOutputs = (binding: FrontierBindings) => binding[FrontierOutputs];

/** @internal Shared with View.circuit. */
// oxlint-disable-next-line anti-slop/no-unknown-parameters -- Route metadata is checked structurally before it is used.
export const isFrontierCollection = (collection: unknown) =>
  Predicate.hasProperty(collection, "schema") &&
  collection.schema === Streamsy.Frontier &&
  Predicate.hasProperty(collection, "key") &&
  collection.key === "stream";

const frontierCollections = (value: RoutedMap[string]) => {
  if (!Predicate.hasProperty(value, "collections") || !Predicate.isObject(value.collections))
    return [];

  const { collections } = value;

  return Array.filter(Record.keys(collections), (name) => isFrontierCollection(collections[name]));
};

/** @internal Shared with View.circuit. */
export const validateFrontier = (outputs: RoutedMap, commit: Pick<Commit<never>, "name">) => {
  // Both accepted and frontier rows use the Commit's output batches.
  if (!supportsAccepted(commit))
    throw new RangeError("frontier requires Commit.transaction or Commit.producer");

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

const movedFrontiers = (
  inputs: InputMap,
  unit: Pick<Unit, "ranges">,
): ReadonlyArray<Streamsy.Frontier> => {
  const rows: Streamsy.Frontier[] = [];

  for (const [name, range] of Record.toEntries(unit.ranges)) {
    const input = inputs[name];

    if (input !== undefined && range.nextOffset > range.from)
      rows.push({ stream: input.id, offset: range.nextOffset });
  }

  return rows;
};

const isFrontierUpsert = Schema.is(
  Schema.Struct({
    value: Streamsy.Frontier,
    headers: Schema.Struct({ operation: Schema.Literal("upsert") }),
  }),
);

/** @internal Shared with View.circuit. */
export const unitFrontiers = (
  inputs: InputMap,
  unit: Pick<Unit, "ranges">,
  batch: Slices<InputMap>,
) => {
  const rows = new Map<string, Streamsy.Frontier>();

  for (const [name, slice] of Record.toEntries(batch)) {
    const input = inputs[name];

    if (input === undefined) continue;
    const types = frontierCollections(input);

    if (types.length === 0) continue;

    for (const item of slice.items) {
      if (
        !Predicate.hasProperty(item, "type") ||
        !Predicate.isString(item.type) ||
        !Array.contains(types, item.type) ||
        !isFrontierUpsert(item)
      )
        continue;
      const row = item.value;
      const previous = rows.get(row.stream);

      if (previous === undefined || row.offset > previous.offset) rows.set(row.stream, row);
    }
  }

  for (const row of movedFrontiers(inputs, unit)) {
    const previous = rows.get(row.stream);
    // Keep direct inputs after forwarded sources, including a source that appears in both.
    rows.delete(row.stream);
    rows.set(row.stream, previous !== undefined && previous.offset > row.offset ? previous : row);
  }

  return Array.fromIterable(rows.values());
};

/** Append frontier rows to the buffers before the Commit writes any output. */
export const frontierResult = (
  result: Result,
  collections: ReadonlyMap<string, string>,
  inputs: InputMap,
  unit: Unit,
  batch: Slices<InputMap>,
): Result => {
  if (result === undefined || !("outputs" in result)) return result;

  const rows = unitFrontiers(inputs, unit, batch);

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
