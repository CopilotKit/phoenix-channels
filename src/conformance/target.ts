import type { Frame, UnreadableMessage } from "../testing/phoenix-test-socket.js";

/** How one connection proves who it is. Exactly one member is set. */
export interface Credential {
  /** Sent in the subprotocol header, as the official client's `authToken` option sends it. */
  readonly authToken?: string;
  /** Sent as query-string parameters, as the official client's `params` option sends them. */
  readonly params?: Readonly<Record<string, string>>;
}

/** A message and the exact response of its reply. */
export interface PushExpectation {
  /** The event of the message. */
  readonly event: string;
  /** The payload of the message. */
  readonly payload: Record<string, unknown>;
  /** The exact response of the reply. */
  readonly response: Record<string, unknown>;
}

/** One topic that a join will be accepted on, and what can be sent on it. */
export interface TopicInstance {
  /** The name of the topic. */
  readonly topic: string;
  /** The payload of the join. */
  readonly payload: Record<string, unknown>;
  /** The exact response of the join's ok reply. */
  readonly okResponse: Record<string, unknown>;
  /** A message that is answered ok. */
  readonly okPush?: PushExpectation;
  /** A message that is answered with an error. It must change nothing on the server. */
  readonly errorPush?: PushExpectation;
  /** A message that makes the topic's handler fail. */
  readonly crashPush?: { readonly event: string; readonly payload: Record<string, unknown> };
}

/** A kind of topic that the server lets a caller join. */
export interface TopicProfile {
  /** A new topic instance. Called once for each case that needs one. */
  fresh(): Promise<TopicInstance>;
  /** A join that the server refuses, with the exact response of its error reply. */
  refused(): Promise<{
    topic: string;
    payload: Record<string, unknown>;
    response: Record<string, unknown>;
  }>;
}

/** The echo test topic. Only a server built for these tests offers it. */
export interface EchoProfile {
  /** The topic name for one test, for example `echo:${name}`. */
  topic(name: string): string;
  /**
   * The largest text frame the server takes, in bytes. A frame of exactly this size is
   * answered; a frame one byte longer closes the socket with 1009.
   */
  readonly maxFrameBytes?: number;
}

/** One socket path of the server, and what it offers. */
export interface SocketProfile {
  /** A short name for reports, for example `header` or `query`. */
  readonly label: string;
  /** The socket path's address, without `/websocket`: `ws://127.0.0.1:4000/socket`. */
  readonly url: string;
  /**
   * A valid credential. Called once for each client the suite makes. A credential in the
   * query string may work once: the suite asks for a new one before the same client connects
   * a second time. A credential in the subprotocol header must be accepted every time its
   * client connects: the official client keeps the token it was made with, and sends it again
   * at every reconnect.
   */
  credential(): Promise<Credential>;
  /** A credential the server checks and refuses. */
  badCredential(): Promise<Credential>;
  /** A credential the server refuses with its own status, headers and body. */
  readonly customRefusal?: {
    /** The credential that is refused this way. */
    credential(): Promise<Credential>;
    /** The status of the refusal. */
    readonly status: number;
    /** Headers the refusal carries. Names are compared without regard to case. */
    readonly headers: Readonly<Record<string, string>>;
    /** The exact body of the refusal. */
    readonly body: string;
  };
  /** A topic that no pattern of this socket matches. */
  readonly unmatchedTopic: string;
  /**
   * The server closes a socket that sent nothing for this long. Absent: it never does.
   * It is at least twice the quiet wait of the run (1000 or more with the default waits): a
   * case holds a socket silent for one quiet wait and requires it to be open afterwards. And
   * it is on a socket that is not the first and has no `topic` and no `echo` profile: the
   * cases on those hold a socket silent for longer.
   */
  readonly idleTimeoutMs?: number;
  /** A topic the server lets the caller join. */
  readonly topic?: TopicProfile;
  /** The echo test topic. */
  readonly echo?: EchoProfile;
}

/** A server, described to the conformance suite. */
export interface ConformanceTarget {
  /** A name for reports. */
  readonly name: string;
  /** One or more socket paths. */
  readonly sockets: readonly SocketProfile[];
  /** Makes the server close every socket as at a planned stop. The server may be gone afterwards. */
  readonly plannedStop?: {
    /**
     * Asks for the planned stop, and resolves at once: it does not wait for the sockets to
     * close or for the server to exit. Cases S01 and S02 begin to judge when it resolves,
     * and the official client tries to connect again 100 ms after its close, so a `run()`
     * that resolves later than that fails both cases on a right server. The runner waits
     * for it no longer than the deadline of those cases: `withinMs` and 10 seconds.
     */
    run(): Promise<void>;
    /** The server closes every socket within this long. */
    readonly withinMs: number;
    /**
     * A known difference of this server, declared: at a planned stop it closes a socket that
     * holds no topic with 1000, not 1012. Case S02 is then not offered. The reference server
     * has this difference. A server built on this package must not.
     */
    readonly socketWithoutTopicCloses?: 1000;
  };
}

/** How one case ended. A case the target does not offer is never counted as passed. */
export type CaseStatus = "pass" | "fail" | "not-offered";

/** The result of one case. */
export interface CaseResult {
  /** The id of the case. */
  readonly id: string;
  /** The title of the case. */
  readonly title: string;
  /** How the case ended. */
  readonly status: CaseStatus;
  /** Why the case failed. Absent when it did not. */
  readonly error?: string;
  /** How long the case ran. */
  readonly durationMs: number;
  /**
   * For each socket the case opened: its label, its driver, every frame the server sent, and,
   * when there is one, everything it sent that is not a frame. A case with such a message has
   * failed.
   */
  readonly transcript: readonly {
    socket: string;
    driver: "raw" | "official";
    frames: readonly Frame[];
    unreadable?: readonly UnreadableMessage[];
    /** What the case declared for the socket: the runner compared the socket with this. */
    declared: {
      upgrade:
        | "accepted"
        | "refused"
        | { status: number; body: string; headers?: Readonly<Record<string, string>> };
      frames: readonly Frame[];
      end: "open" | { by: "server"; code: number };
    };
    /**
     * How the connection ended: by the server, by the network, or by this side when the
     * runner closed what the case left open. Absent: the connection was never made, or an
     * official client ended it itself.
     */
    ended?: { by: "server" | "network" | "test"; code: number | null };
  }[];
}

/** The result of a run of the suite. */
export interface ConformanceReport {
  /** The name of the target. */
  readonly target: string;
  /** One result for each case that was selected, in the order the cases ran. */
  readonly results: readonly CaseResult[];
  /** The ids of the cases that passed. */
  readonly passed: readonly string[];
  /** The ids of the cases that failed. */
  readonly failed: readonly string[];
  /** The ids of the cases the target does not offer. */
  readonly notOffered: readonly string[];
  /**
   * Whether the run can be read as a pass: no case failed, at least one case ran and
   * passed, and every case that was not offered is one the caller said it accepts.
   */
  readonly ok: boolean;
  /** Why the run is not a pass, in words. Empty when it is. */
  readonly why: readonly string[];
}

/** What a caller may set for one run. */
export interface RunOptions {
  /** Run only these case ids. */
  readonly only?: readonly string[];
  /**
   * The case ids the caller accepts as not offered by this target. A case that is not
   * offered and is not named here makes the run not a pass.
   */
  readonly acceptNotOffered?: readonly string[];
  /** Waits, in milliseconds. Defaults: reply 5000, open 5000, quiet 500. Tests lower them. */
  readonly timing?: {
    readonly replyMs?: number;
    readonly openMs?: number;
    readonly quietMs?: number;
  };
  /** Receives one line for each case as it ends. */
  readonly log?: (line: string) => void;
}

/** What a reader can know of a case without running it. */
export interface ConformanceCaseInfo {
  /** The id of the case. Ids and their order do not change. */
  readonly id: string;
  /** What the case checks, in a few words. */
  readonly title: string;
  /** What the target must offer, in words; `null` when a socket is enough. */
  readonly needs: string | null;
  /** The design section or the client line that requires the behaviour. */
  readonly requiredBy: string;
}
