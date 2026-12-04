---
subject: Local views changes and automatic transactions
packages:
  "group:streamsy": minor
---

## Typed `View.local` changes and an automatic transaction

`View.upsert(state, collection, value)` and `View.remove(state, collection, key)` build the input changes of a local circuit. The compiler checks the collection name (and for `View.upsert`, the value) against the State class. `View.upsert` takes the collection schema's encoded row, does not encode or check it, and takes the key from the collection's key field, so it cannot fail. A seed can now mix rows of several State classes. `LocalSeedRow`, the upsert form of `LocalInputChange` that `open` takes in `seed`, is now exported. `LocalInputChange` keeps its shape.

**Breaking change:** `open`, `apply` and `close` of a local circuit now join the host transaction open on the calling fiber, or start one and commit it when none is open. A call outside `host.transaction` no longer fails with `ViewFault` ("Local Views require the active host transaction on this fiber"). Code that wraps each call in `host.transaction` keeps working, and one `host.transaction` around several calls still commits or rolls them back together. A local call from a fiber forked inside `host.transaction`, or inside the transaction of another host, is now a defect instead of a `ViewFault`.

`View.local` now takes `params` as any schema record (`LocalParams`), such as `Schema.Finite` or a `Schema.Struct`, not only string codecs. Views reads only each schema's `Type`, to type the parameter expressions and the values `open` takes. Nothing decodes or encodes the params. `LocalParamValues` and `LocalParameterExpressions` are exported for code that wraps `View.local`. `LocalDefinition` and `LocalOpenArgs` take a `LocalParams` record, which every `StreamRoute.ParamCodecs` record still satisfies.

`@streamsy/sync` passes `Sync.query` args to `View.local` as they are, and its `SeedRow` is `LocalSeedRow`.

| Before                                                                                                        | After                                                                |
| ------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- |
| `{ state: Orders.key, collection: "order", kind: "upsert", key: "o1", value } satisfies LocalInputChange`     | `View.upsert(Orders, "order", value)`                                |
| `{ state: Orders.key, collection: "order", kind: "delete", key: "o1" } satisfies LocalInputChange`            | `View.remove(Orders, "order", "o1")`                                 |
| `Extract<LocalInputChange, { readonly kind: "upsert" }>`                                                      | `LocalSeedRow`                                                       |
| `yield* host.transaction(circuit.apply(changes))`, and a bare `circuit.apply(changes)` fails with `ViewFault` | `yield* circuit.apply(changes)` commits on its own                   |
| A local call from a fiber forked inside a transaction or on another host fails with `ViewFault`               | It is a defect                                                       |
| `params` needs string codecs, such as `{ minimum: Schema.FiniteFromString }`                                  | `params: { minimum: Schema.Finite }`, or any schema with that `Type` |

```ts
import { View, type LocalInputChange } from "@streamsy/views";

// Before
const order = {
  state: Orders.key,
  collection: "order",
  kind: "upsert",
  key: "o1",
  value: { orderId: "o1", customerId: "c1", total: 12 },
} satisfies LocalInputChange;
const apply = host.transaction(circuit.apply([order]));

// After
const order = View.upsert(Orders, "order", { orderId: "o1", customerId: "c1", total: 12 });
const apply = circuit.apply([order]);
```

See [Maintain local views](https://streamsy.dev/docs/views/local) and [`View.local`](https://streamsy.dev/docs/reference/views#viewlocal).
