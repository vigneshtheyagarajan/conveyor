// Handler for bench/wakeup-latency.ts: records when each job started (ms since the epoch).
import { appendFileSync } from "node:fs";

export default {
  ping: ({ job }) => void appendFileSync(process.env.CONVEYOR_LATENCY_LOG, JSON.stringify({ id: job.id, startedAt: Date.now() }) + "\n"),
};
