---
packages:
  "group:streamsy": minor
---

## Placements, object links and circuits keep their declarations readable

A placement and an object link now keep what they were declared with, so a tool can read them without calling them.

- `Placement.byRoute(rules)` returns a placement with `rules`: the rules you passed, in order. `Placement.byStream()` and `Placement.byKey()` leave `rules` unset. The rule type is exported as `PlacementRule`.
- `ObjectLink.make(options)` returns a link with `access` (`"read"`, `"append"` or `"full"`) and `placement`, next to the existing `group` and `prefix`.

```ts
const placement = Placement.byRoute([
  Placement.rule({ stream: Notes, owner: ({ user }) => `user-${user}` }),
]);
const link = ObjectLink.make({ group, prefix: "/__notes", placement, access: "read" });

link.access; // "read"
link.placement.rules?.length; // 1
```

Routing does not change. The router still calls `placement.name`.

### Circuits describe themselves

`View.describe(declaration)` returns a plain, frozen description of a `View.circuit` or `View.circuitOutputs` declaration: its input collections, its output States, and each view's operators with their kinds and edges. Operator names match the `operator` that `ViewDataFault` and `PlanCheckFailed` report. The description holds no expressions. Any other value gives `Option.none()`.

```ts
const description = Option.getOrThrow(View.describe(circuit));

description.sources; // [{ state: "@streamsy/core/Stream/Shop", collection: "order" }, ...]
description.views[0]?.operators; // [{ name: "filter/0", kind: "filter", inputs: [...] }, ...]
```

The new types `CircuitDescription`, `CircuitSource`, `CircuitOutput`, `CircuitView`, `CircuitOperator` and `CircuitOperatorInput` are exported from `@streamsy/views`.
