---
packages:
  "group:streamsy": minor
---

## Placements and object links keep their declarations readable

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
