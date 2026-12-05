---
packages:
  "group:streamsy": minor
---

## `objectHandlers` rejects an `AlarmSlot` in `layer`

**Breaking change (types only):** in `@streamsy/alchemy/cloudflare`, `objectHandlers` no longer accepts a `layer` that provides `AlarmSlot`. That was the 0.17 way to run exclusive mode, with `alarmSlotLayer`. Since 0.18 the host's callback slot replaces it, so the object ran in shared mode without notice. Now it is a compile error:

```text
Property '"Pass AlarmSlot as the alarm option, not in layer"' is missing in type 'Layer<AlarmSlot | ...>'
```

```ts
// 0.17 form: compiled, but ran in shared mode
Host.objectHandlers({
  app,
  layer: Layer.mergeAll(DurableObjectStorage.layer(streams, options), AlarmSlot.native(storage)),
});

// Now
Host.objectHandlers({
  app,
  layer: DurableObjectStorage.layer(streams, options),
  alarm: AlarmSlot.native(storage),
});
```

The check reads the type of `layer` that TypeScript infers, so a call that passes explicit type arguments to `objectHandlers` skips it. Runtime behaviour does not change.

See [`Alchemy.objectHandlers`](https://streamsy.dev/docs/reference/alchemy/cloudflare#alchemyobjecthandlers) and [Alarms](https://streamsy.dev/docs/servers/cloudflare/alarms).
