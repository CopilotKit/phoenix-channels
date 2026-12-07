# @copilotkit/phoenix-channels

The server side of the [Phoenix Channels](https://hexdocs.pm/phoenix/channels.html) protocol for
Node.js: wire format version 2, over websocket. A client that speaks to a Phoenix server, such as
the official `phoenix` JavaScript client, speaks to this server unchanged.

The package has three parts:

- the **server**, the root import: a host gives it its socket paths and a Node HTTP server;
- the **conformance suite**: wire-level cases that say what a server must answer, and a runner
  that runs them against any server you describe to it;
- the **raw socket test client** that the suite and your own tests use to send exactly the
  frames they choose.

## Install

```sh
npm install @copilotkit/phoenix-channels
```

The package needs Node.js 22 or later. It ships ESM and CommonJS builds with types.

## Compatibility

- Phoenix Channels wire format version 2 (`vsn=2.0.x`, the JSON serializer), as Phoenix 1.8
  speaks it. Wire format version 1 and long-poll are not served.
- Clients: the official `phoenix` JavaScript client 1.8 (the suite drives 1.8.17), and any client
  that speaks to a Phoenix 1.8 server over websocket.
- Node 22 or newer.

## What it is not

- No long-poll transport.
- No presence.
- No binary frames, no compression, no wire format version 1.
- No passing of messages between processes: a broadcast reaches the subscribers in one process.
- No origin check: a host that wants one reads the request's headers in its `connect`.
- Nothing of Phoenix beyond channels.

## Use

Node 22 or newer is needed.

```js
import { createServer } from "node:http";
import { createPhoenixServer, defineSocket } from "@copilotkit/phoenix-channels";

const socket = defineSocket({
  path: "/socket", // served at /socket/websocket
  maxFrameBytes: 1024 * 1024,
  idleTimeoutMs: 60_000,
  connect: async ({ params }) =>
    (await isValidToken(params.get("token")))
      ? { accept: true, assigns: { user: "placeholder" } }
      : { accept: false, status: 403 },
  topics: [
    {
      pattern: "room:*",
      join: () => ({
        ok: true,
        callbacks: { handleIn: ({ payload }) => ({ status: "ok", response: payload }) },
      }),
    },
  ],
});

const server = createPhoenixServer({ sockets: [socket] });
const http = createServer((request, response) => response.writeHead(404).end());
server.attach(http);
http.listen(4000, "127.0.0.1");
```

`isValidToken` stands for the host's own check. The package serves the websocket of each path;
every other request stays with the HTTP server's own listener.

## What the host decides

| Callback or setting                   | What the host decides                                                                                             |
| ------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `connect(request)`                    | Accept an upgrade request, with a value kept for the connection, or refuse it with a status, headers and a body   |
| `maxFrameBytes`, `idleTimeoutMs`      | The largest text frame a path takes (one byte more closes with 1009), and how long a silent socket stays (1002)   |
| `parse(text)`                         | How the text of each incoming frame is parsed. Left out: `JSON.parse`                                             |
| `topics[].join(request)`              | Accept a join, with a response and the topic's callbacks, or refuse it with a response                            |
| `handleIn(message)`                   | Answer one message: a reply, or nothing now and `joined.reply(ref, …)` later                                      |
| `terminate(end)`                      | What to do when the topic ends: the client left, the host closed it, a callback failed, a second join, the socket |
| `onError(error, where)`               | Where a failing callback is reported. Left out: one line on `console.error`                                       |
| `joined.push`, `server.broadcast`     | Send to one joined topic, or to every socket that joined a topic                                                  |
| `joined.enqueue`, `joined.close`      | Put work on a topic's queue; end a topic from the server's side                                                   |
| `server.subscribers`, `bufferedBytes` | The joined topics of one name; the bytes a socket has not yet written                                             |

Each joined topic takes one input at a time, in order: a message, a leave, or a task. Two topics
do not wait for each other. A socket takes no other frame while a join is decided.

## Closing every socket

```js
admitting = false; // connect accepts with closeWith from now on; joins refuse
await recordWhatIsHeld(); // the host's own step
await server.closeAll({ code: 1012, drainMs: 5_000, forceAfterMs: 1_000 });
await server.settled(); // no callback of the host is running
```

`closeAll` guarantees this:

- At the call every socket stops taking frames. What it had already received goes on.
- A socket is closed with the code as soon as it has nothing left to answer, and at `drainMs`
  whatever it still holds. Nothing of the server's own comes before the close frame.
- A connection the client has not ended `forceAfterMs` after the close frame is destroyed, and
  counted in `forced`.
- The promise resolves when every such connection has ended, and never rejects. A socket whose
  upgrade completes while it is pending is closed too. A second call returns the same promise.
  Afterwards the server works as before.

The host turns new connections away in its own `connect`, and bounds `settled()` with its own time.
To keep every client on the websocket path (a client that meets an HTTP status may not try
again), it accepts them and closes them at once:

```js
connect: () => ({
  accept: true,
  assigns: null,
  closeWith: { code: 1012, reason: "service restart" },
});
```

The client sees the `101`, then the close frame. The socket reads no frame and is counted by
`socketCount()` until its connection ends.

## Where it differs from a Phoenix server

| A Phoenix server                                                         | This package                              |
| ------------------------------------------------------------------------ | ----------------------------------------- |
| Accepts wire format version 1, and a request with no `vsn`               | 403                                       |
| Has no limit on a frame                                                  | 1009 for a frame over `maxFrameBytes`     |
| Takes a frame of more than five members, or a payload that is not object | 1011                                      |
| Decodes a token of the subprotocol header in the standard alphabet only  | Both base64 alphabets                     |
| Lets what the server sends push back the idle limit                      | Only what the client sends                |
| Hands a binary message to the channel                                    | 1011                                      |
| At a planned stop, closes a socket that holds no topic with 1000         | Every socket gets the code the host gives |

`echoRoute`, exported from `@copilotkit/phoenix-channels/testing` beside the raw client, is the
echo test topic of the conformance suite. It and the raw client are for tests.

## Run the suite against a server

Node 22 or newer is needed. Describe the server in a target file:

```js
// my-target.mjs
export default {
  name: "my-server",
  sockets: [
    {
      label: "main",
      // The socket path, without "/websocket".
      url: "ws://127.0.0.1:4000/socket",
      // Called once for each client the suite makes. Return { authToken } to
      // send the credential in the subprotocol header, or { params } to send
      // it in the query string. A token in the query string may work once. A
      // token in the header must be accepted again when its client reconnects.
      credential: async () => ({ params: { token: "a-valid-token" } }),
      badCredential: async () => ({ params: { token: "not-a-token" } }),
      // A topic that no pattern of this socket matches.
      unmatchedTopic: "nothing:here",
    },
  ],
};
```

Then run the command:

```sh
phoenix-channels-conformance my-target.mjs --report report.json
```

It prints one line for each case and the three counts. `--only A08,A09` runs a selection.
`--not-offered A05,S02` names the cases you accept as not offered by this server.

| Exit | When                                                                                                                         |
| ---- | ---------------------------------------------------------------------------------------------------------------------------- |
| 0    | The run is a pass: no case failed, at least one case ran and passed, and every case that was not offered is one you accepted |
| 1    | The run is not a pass. The command says why, one line for each reason: `Not a pass: …`                                       |
| 2    | The command line, the selection or the target file cannot be used. An option given twice is such an error                    |

Exit 0 is a pass of the selection that was named, not of the whole suite: `--only A01` exits 0
with one case run.

The same suite runs from code:

```js
import { runConformance } from "@copilotkit/phoenix-channels/conformance";
import target from "./my-target.mjs";

const report = await runConformance(target, { acceptNotOffered: ["A05", "S02"] });
console.log(report.ok, report.why, report.passed, report.failed, report.notOffered);
```

Read `report.ok`, not the length of `report.failed`: a run in which nothing ran has no failure.

A target can describe more than the example does: a topic the server lets a caller join, an idle
timeout, a refusal with its own status and body, a planned stop, and the echo test topic. A case
whose need the target does not describe is reported `not-offered`. It is never counted as passed.
An idle timeout is at least twice the quiet wait of the run (1000 ms or more with the default
waits), on a socket that is not the first and has no topic.

A case declares what the server may do on each socket it opens, and the runner compares. What
fails a case is anything the case did not declare, on any socket, from the answer to the
upgrade request to the end of the connection: another answer to the upgrade request, a frame
more or a frame less, anything that is not a frame of wire format version 2 (a binary frame
included), a close that nothing caused, a byte after a close frame. A socket that the case
only opened is compared too: no frame, and still open.

## The cases

| Group | Cases      | What they check                                                                                                                                                                                                 | What the target must describe          |
| ----- | ---------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------- |
| A     | A01 to A14 | The upgrade request and its refusals, the heartbeat, frames on a topic that was never joined, a text that is not a frame, the idle timeout                                                                      | A socket. A05 and A14 need more        |
| B     | B01 to B11 | Join, refused join, leave, messages and their replies, a second join, an old join reference, a handler that fails, rejoin after a failure and a reconnect                                                       | A topic the server lets a caller join  |
| E     | E01 to E08 | Replies with a payload, a message the server pushes, a broadcast, no reply, one input at a time, a join that fails, a topic the server closes, a frame at the limit and a frame over it                         | The echo test topic                    |
| S     | S01, S02   | A planned stop closes a socket with code 1012, and the client connects again. S01 holds a joined topic; S02 holds none. Both are seen at one stop, and they run last, because the server may be gone afterwards | A planned stop. S01 also needs a topic |

The package's own server passes all 35 cases, S02 included, with nothing not offered.

At a planned stop the reference server, Phoenix 1.8 on Bandit, closes a socket that holds no
topic with 1000, and the official client does not connect again after 1000. A target for such
a server states this with `plannedStop.socketWithoutTopicCloses: 1000`, and S02 is then
reported `not-offered`. A server built on this package closes every socket with 1012. The
runner asks for the stop once, and each of the two cases opens its own sockets before it and
is judged on them alone.

On Node 22 the official client does not try again by itself after a refused upgrade request,
because Node 22's websocket reports the refusal as an error with no close. So A07 makes the
second attempt itself, on every Node, and requires both refusals.

The cases drive the official `phoenix` client, version 1.8.17, and the raw socket test client.
`cases`, exported beside `runConformance`, lists each case with its title and what it needs.

## Limits

What a target must do so that the suite can judge it, and what the suite does not see:

- **The planned stop.** `plannedStop.run()` asks for the stop and resolves at once. S01 and S02
  begin to judge when it resolves, and the official client tries to connect again 100 ms after
  its close. So a `run()` that resolves later than that fails both cases on a right server. Do
  not wait in `run()` for the sockets to close or for the server to exit. Whether the server
  still listens after the stop makes no difference.
- **A target that never answers.** A case has a deadline: 10 seconds, more for A14 and for the
  two cases of the planned stop. It holds every function of the target that the case calls.
  `plannedStop.run()` has the deadline of the cases that wait for it, `withinMs` and 10
  seconds. A target file has one minute to give its target. A function that never settles
  fails the cases that reach it, or ends the command with exit 2: it does not hold the run.
  The suite cannot end a function that never gives control back, such as a loop with no end.
- **Why a socket closed.** A server that closes a socket with 1012 by itself, within `withinMs`
  of the stop, passes S01 and S02. Declare a `withinMs` no longer than the stop needs.
- **After a case.** A frame that comes later than one quiet wait after a case has ended is not
  seen.
- **Through the official client** the suite does not see the status and the body of a refusal,
  or anything after a close frame. The raw client sees both.
- **Of a close frame** the suite compares who sent it and its code, not its reason text. Of an
  accepted upgrade request it compares the subprotocol the answer chose, and no other header;
  of a refusal the status, the body and the headers that the case names.

## The raw socket test client

```js
import { PhoenixTestSocket } from "@copilotkit/phoenix-channels/testing";

const socket = new PhoenixTestSocket("ws://127.0.0.1:4000/socket/websocket", { token: "t" });
await socket.opened();
socket.sendFrame([null, "1", "phoenix", "heartbeat", {}]);
```

It is an upgrade request and a frame parser on Node's own modules, so a test can read how the
upgrade was answered, send a frame with references of its own choice, cut the connection with no
close frame, and read how the server closed it.

## Develop

```sh
pnpm install
pnpm format:check && pnpm lint && pnpm typecheck && pnpm test && pnpm build && pnpm test:exports
```

## Release

To release, change `version` in `package.json` in a pull request and merge it to `main`. The
`Release` workflow (`.github/workflows/publish-release.yml`) then publishes that version to npm
with trusted publishing and provenance, and makes the `v<version>` tag and GitHub release. If
the version is already on npm, the workflow does nothing.

## Licence

MIT, see [LICENSE](LICENSE). Maintained by CopilotKit.
