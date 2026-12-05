import { Effect, Layer } from "effect";
import { Streamsy } from "@streamsy/core";
import { Http } from "@streamsy/http";
import { DurableObjectStorage } from "@streamsy/storage/durable-object";
import { AlarmSlot } from "@streamsy/cloudflare/portable";
import { objectHandlers } from "../src/cloudflare.ts";

declare const storage: Parameters<typeof AlarmSlot.native>[0] &
  Parameters<typeof DurableObjectStorage.layer>[1]["client"]["storage"];

const streams = Streamsy.group(Streamsy.Wildcard);

const app = Http.routes(streams, { prefix: "/streams", access: "full" });

const stored = DurableObjectStorage.layer(streams, { client: { storage } });

// Shared mode.
export const shared = Effect.suspend(() => objectHandlers({ app, layer: stored }));

// Exclusive mode: the slot is the `alarm` option.
export const exclusive = Effect.suspend(() =>
  objectHandlers({ app, layer: stored, alarm: AlarmSlot.native(storage) }),
);

// The 0.17 form put the slot in `layer`, where the host's callback slot replaced it.
export const slotInLayer = Effect.suspend(() =>
  objectHandlers({
    app,
    // @ts-expect-error Pass AlarmSlot as the alarm option, not in layer.
    layer: Layer.mergeAll(stored, AlarmSlot.native(storage)),
  }),
);

export const slotProvidedInLayer = Effect.suspend(() =>
  objectHandlers({
    app,
    // @ts-expect-error Pass AlarmSlot as the alarm option, not in layer.
    layer: stored.pipe(Layer.provideMerge(AlarmSlot.native(storage))),
  }),
);
