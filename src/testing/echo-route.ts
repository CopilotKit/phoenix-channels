import type { JsonObject, Reply, TopicRoute } from "../server/types.js";

/*
 * The echo test topic of the conformance suite, as a route of the package's server. On the
 * wire it does this, and nothing else:
 *
 *   a join with {}                 accepts, with the response {}
 *   a join with {"refuse": R}      refuses, with the response {"reason": R}
 *   a join with {"crash": true}    its join fails
 *   echo, with a payload           an ok reply whose response is the payload
 *   fail, with a payload           an error reply whose response is the payload
 *   push_back {event, payload}     pushes the event to this socket, then replies ok
 *   broadcast {event, payload}     broadcasts the event to the topic, then replies ok
 *   no_reply                       nothing
 *   slow {ms}                      waits, then replies ok; takes no other input meanwhile
 *   crash                          its handler fails
 *   close_topic                    closes the topic from the server's side
 */

const ok: Reply = { status: "ok", response: {} };

function asObject(value: unknown): JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? Object.fromEntries(Object.entries(value))
    : {};
}

/**
 * The echo topic of the conformance suite, as a route. For tests only.
 * `broadcast` is how the topic reaches the other subscribers: hand in the server's own.
 */
export function echoRoute<A>(
  pattern: string,
  broadcast: (topic: string, event: string, payload: JsonObject) => number,
): TopicRoute<A> {
  return {
    pattern,
    join: ({ payload, joined }) => {
      if (payload.refuse !== undefined) return { ok: false, response: { reason: payload.refuse } };
      if (payload.crash === true) throw new Error("The echo topic was asked to fail its join.");
      return {
        ok: true,
        response: {},
        callbacks: {
          handleIn: async (message) => {
            const sent = message.payload;
            switch (message.event) {
              case "echo":
                return { status: "ok", response: sent };
              case "fail":
                return { status: "error", response: sent };
              case "push_back":
                joined.push(String(sent.event), asObject(sent.payload));
                return ok;
              case "broadcast":
                broadcast(joined.topic, String(sent.event), asObject(sent.payload));
                return ok;
              case "no_reply":
                return undefined;
              case "slow":
                await new Promise((resolve) => setTimeout(resolve, Number(sent.ms)));
                return ok;
              case "close_topic":
                joined.close();
                return undefined;
              case "crash":
                throw new Error("The echo topic was asked to fail.");
              default:
                throw new Error(`The echo topic does not know the event ${message.event}.`);
            }
          },
        },
      };
    },
  };
}
