/**
 * The conformance suite: wire-level cases for a server that speaks the Phoenix
 * Channels protocol, and the runner that runs them against a described target.
 *
 * @packageDocumentation
 */
export { cases, runConformance } from "./conformance/runner.js";
export type {
  CaseResult,
  CaseStatus,
  ConformanceCaseInfo,
  ConformanceReport,
  ConformanceTarget,
  Credential,
  EchoProfile,
  PushExpectation,
  RunOptions,
  SocketProfile,
  TopicInstance,
  TopicProfile,
} from "./conformance/target.js";
