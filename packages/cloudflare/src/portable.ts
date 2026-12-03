/**
 * The `@streamsy/cloudflare` exports that load outside workerd. Import from
 * here in code that Node or Bun also loads, such as an Alchemy stack, whose
 * plan and deploy phases import the worker module in the CLI process. The
 * root entry adds `StreamsyObject`, which loads `cloudflare:workers`.
 *
 * @module
 */
export type { LiveConfiguration, LiveSocketOptions } from "./live-socket.ts";

export { Placement } from "./placement.ts";

export { rule } from "./placement.ts";

export { router, type RouterOptions } from "./router.ts";

export {
  Wakeup,
  Wakeups,
  type WakeupHost,
  type WakeupProgress,
  type WakeupSource,
} from "./wakeup.ts";

export { AlarmSlot, type AlarmStorage } from "./alarm.ts";

export { ObjectStreams, type ObjectFetch, type ObjectStreamsOptions } from "./object-streams.ts";

export {
  ObjectLink,
  type LinkAccess,
  type LinkClient,
  type LinkRoutes,
  type ObjectLinkOptions,
} from "./object-link.ts";
