---
packages:
  "group:streamsy": minor
---

## Placements, object links and circuits keep their declarations readable

A placement and an object link now keep what they were declared with, so a tool can read them without calling them.

- `Placement` is now a union on `kind`: `"stream"` from `Placement.byStream()`, `"key"` from `Placement.byKey()`, and `"route"` from `Placement.byRoute(rules)`. Only a `"route"` placement has `rules`: the rules you passed, in order. The rule type is exported as `PlacementRule`.
- The `stream` of a rule built from a stream class exposes the class `key` and route `template`, so a tool can tell which stream each rule routes. Both are optional, and a parse-only object is still accepted.
- `ObjectLink.make(options)` returns a link with `access` (`"read"`, `"append"` or `"full"`) and `placement`, next to the existing `group` and `prefix`.

```ts
const placement = Placement.byRoute([
  Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` }),
]);
const link = ObjectLink.make({ group, prefix: "/__notes", placement, access: "read" });

link.access; // "read"
if (link.placement.kind === "route") link.placement.rules[0]?.stream.key; // "@streamsy/core/Stream/Notes"
```

Routing does not change. The router still calls `placement.name`. A `Placement` built by hand as `{ name }` no longer type-checks: add `kind: "key"`, or use `Placement.byKey(name)`.

### Circuits describe themselves

`View.describe(declaration)` returns a plain, frozen description of a `View.circuit` or `View.circuitOutputs` declaration: its input collections, its output States, and each view's operators with their kinds and edges. Operator names match the `operator` that `ViewDataFault` and `PlanCheckFailed` report. The description holds no expressions. Any other value gives `Option.none()`.

```ts
const description = Option.getOrThrow(View.describe(circuit));

description.sources; // [{ state: "@streamsy/core/Stream/Shop", collection: "order" }, ...]
description.views[0]?.operators; // [{ name: "filter/0", kind: "filter", inputs: [...] }, ...]
```

The new types `CircuitDescription`, `CircuitSource`, `CircuitOutput`, `CircuitView`, `CircuitOperator` and `CircuitOperatorInput` are exported from `@streamsy/views`.
