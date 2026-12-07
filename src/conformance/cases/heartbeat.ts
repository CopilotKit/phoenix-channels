import { heartbeat, reply, type ConformanceCase } from "../context.js";

const a08: ConformanceCase = {
  id: "A08",
  title: "each heartbeat on the topic `phoenix` is answered ok, with its own reference",
  needs: null,
  requiredBy: "Phoenix 1.8 socket.ex (the heartbeat clause); official client 1.8.17, sendHeartbeat",
  offered: () => true,
  run: (context) =>
    context.eachSocket(context.target.sockets, async (profile) => {
      const socket = await context.rawOpen(profile);
      const first = reply(null, "1", "phoenix", "ok", {});
      socket.sendFrame(heartbeat("1"));
      await context.arrived(socket, [first]);
      socket.sendFrame(heartbeat("2"));
      await context.transcript(socket, [first, reply(null, "2", "phoenix", "ok", {})]);
    }),
};

/** The cases about the heartbeat. */
export const heartbeatCases: readonly ConformanceCase[] = [a08];
