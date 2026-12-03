/**
 * For host authors. The raw Durable Streams protocol program and the parts a
 * host needs to run it: the stream path service, the shutdown signal that
 * drains live reads, and the live WebSocket frame helpers. Application code
 * uses `Http` from `@streamsy/http` instead.
 *
 * @module
 */
export { app } from "./protocol/program.ts";

export type { HttpOptions } from "./protocol/program.ts";

export { routes } from "./protocol/protocol-routes.ts";

export { streamPath } from "./protocol/stream-path-service.ts";

export { checkReadOptions } from "./protocol/read-program.ts";

export { securityHeaders } from "./protocol/security-headers.ts";

export {
  ShutdownSignal,
  layerShutdownSignal,
  type ShutdownSignalService,
} from "./protocol/shutdown-signal.ts";

export {
  LIVE_SOCKET_PROTOCOL,
  LIVE_PING,
  LIVE_PONG,
  LiveCloseCode,
  openFrame,
  controlFrame,
  nextCursor,
  closeCodeForStatus,
  isLiveUpgrade,
  upgradeRequired,
  type LiveBatch,
  type LiveControlFrame,
  type LiveOpenFrame,
} from "./protocol/live-frames.ts";

export type { HttpLiveMode } from "./protocol/read-query-parser.ts";
