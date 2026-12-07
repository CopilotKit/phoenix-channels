/**
 * A raw socket test client for servers that speak the Phoenix Channels
 * protocol. It is for tests: it sends what a test tells it to and keeps every
 * frame the server sends.
 *
 * @packageDocumentation
 */
export { PhoenixTestSocket } from "./testing/phoenix-test-socket.js";
export { echoRoute } from "./testing/echo-route.js";
export type {
  Frame,
  Handshake,
  PhoenixTestSocketOptions,
  ReceivedPayload,
  SentPayload,
  SocketClose,
  UnreadableMessage,
} from "./testing/phoenix-test-socket.js";
