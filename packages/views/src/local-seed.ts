import { Array } from "effect";
import type { LocalInputChange } from "./local.ts";
import { evaluate, type ExpressionScopes } from "./runtime/expression.ts";
import { asRowKey, encodeRowKey } from "./runtime/key.ts";
import type { Program } from "./sql/planner.ts";

type SeedRow = Extract<LocalInputChange, { readonly kind: "upsert" }>;

type Sources = ReadonlyMap<string, ReadonlyMap<string, ReadonlySet<string>>>;

/** Only filter sources where the planner has proved every consumer uses a direct filter. */
export function compileSeedFilter(program: Program, sources: Sources) {
  const predicates = new Map(
    Array.flatMap(program.nodes, (node) => {
      if (node.kind !== "source") return [];

      const filters = program.pushedFilters.get(node.id);

      return filters === undefined || filters.length === 0
        ? []
        : [[node.sourceId, { node, filters }] as const];
    }),
  );

  const rejects = (sourceId: string, row: SeedRow, parameter: ExpressionScopes["parameter"]) => {
    const source = predicates.get(sourceId);

    if (source === undefined) return false;

    const { key, value } = row;
    const scope = { key, row: value, parameter };

    try {
      for (const filter of source.filters)
        if (evaluate(filter.predicate, scope) !== false) return false;

      // The engine validates keys before evaluating filters. Keep invalid rows
      // so prefiltering cannot hide a data fault.
      const raw = asRowKey(evaluate(source.node.key, scope));

      return encodeRowKey(source.node.stateKey ? String(raw) : raw) === encodeRowKey(key);
    } catch {
      // The engine owns expression faults and can report their view and node.
      return false;
    }
  };

  return (seed: Iterable<SeedRow>, parameter: ExpressionScopes["parameter"]) => {
    const rows = [...seed];

    if (predicates.size === 0) return rows;

    const seen = new Map<ReadonlySet<string>, Set<string>>();

    for (const row of rows) {
      const sourceIds = sources.get(row.state)?.get(row.collection);

      if (sourceIds === undefined) continue;

      const keys = seen.get(sourceIds) ?? new Set<string>();
      seen.set(sourceIds, keys);

      // Preserve the engine's last-write and validation semantics if a seed
      // contains several changes for the same key.
      if (keys.has(row.key)) return rows;

      keys.add(row.key);
    }

    return Array.filter(rows, (row) => {
      const sourceIds = sources.get(row.state)?.get(row.collection);

      if (sourceIds === undefined) return false;

      for (const sourceId of sourceIds) if (!rejects(sourceId, row, parameter)) return true;

      return false;
    });
  };
}
