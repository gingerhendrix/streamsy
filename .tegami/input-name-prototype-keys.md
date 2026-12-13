---
packages:
  "@streamsy/projection": patch
---

## An input named like an `Object.prototype` member gets its final close unit

A binding read the dictionaries of its checkpoint that are indexed by input name, such as the recorded closes, the pinned ranges and the accepted offsets, with a plain property lookup. An input named `constructor`, `toString` or `hasOwnProperty` found the inherited member. After an earlier unit, such an input never got its final close unit and `Projection.lag` never reported it caught up. A pinned unit whose quiet input had such a name failed its retry with `InvalidRecord`. These lookups now read own keys only, and a recorded close needs an own `true`.
