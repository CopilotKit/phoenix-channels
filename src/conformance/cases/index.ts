import type { ConformanceCase } from "../context.js";
import { closeCases, plannedStopCases } from "./close.js";
import { connectCases } from "./connect.js";
import { echoCases } from "./echo.js";
import { heartbeatCases } from "./heartbeat.js";
import { noTopicCases } from "./no-topic.js";
import { topicCases } from "./topic.js";

/** Every case of the suite, in the order it runs. The two cases of the planned stop are always last. */
export const allCases: readonly ConformanceCase[] = [
  ...connectCases,
  ...heartbeatCases,
  ...noTopicCases,
  ...closeCases,
  ...topicCases,
  ...echoCases,
  ...plannedStopCases,
];
