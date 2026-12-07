/**
 * The server side of the Phoenix Channels protocol for Node.js: wire format version 2 over
 * websocket. A host makes one server from its socket paths and hands it a Node HTTP server.
 *
 * @packageDocumentation
 */
export { createPhoenixServer, defineSocket } from "./server/server.js";
export type {
  CloseAllOptions,
  CloseAllResult,
  ConnectDecision,
  ConnectRequest,
  ErrorContext,
  InboundMessage,
  JoinDecision,
  JoinedTopic,
  JoinRequest,
  JsonObject,
  PhoenixServer,
  PhoenixServerOptions,
  Refusal,
  Reply,
  SocketDefinition,
  SocketHandle,
  SocketOptions,
  TopicCallbacks,
  TopicEnd,
  TopicRoute,
  UpgradeSource,
} from "./server/types.js";
