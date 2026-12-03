/**
 * For host authors. The object runtime that `StreamsyObject.make` and the
 * Alchemy adapter share. No signature here names a Cloudflare Workers type,
 * and this entry does not load `cloudflare:workers`, so it runs in Node and
 * Bun as well as in workerd.
 *
 * @module
 */
export { acquireObject, providedApp, unavailable, type ObjectApp } from "./object-runtime.ts";

export { AlarmSlot } from "./alarm.ts";

export { withLinks } from "./links.ts";

export { isReserved, resolvePlacement } from "./router.ts";

export { Placement } from "./placement.ts";

export { objectTransportError } from "./object-streams.ts";
