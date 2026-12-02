// Handlers for test/integration/postgres-e2e.test.ts. Every run appends a line to the file in
// CONVEYOR_E2E_LOG (job, flow key, process, when it started and ended), so the test can count
// how many times each job ran, and in which order, across worker processes.
import { appendFileSync } from "node:fs";

const log = (line) => appendFileSync(process.env.CONVEYOR_E2E_LOG, JSON.stringify(line) + "\n");

export default {
  step: async ({ job }) => {
    const start = Date.now();
    await new Promise((r) => setTimeout(r, job.payload?.ms ?? 100));
    log({ id: job.id, key: job.flowKey, pid: process.pid, start, end: Date.now() });
    return { step: job.flowKey };
  },
  join: async (ctx) => {
    const start = Date.now();
    const deps = await ctx.dependencies();
    log({ id: ctx.job.id, key: ctx.job.flowKey, pid: process.pid, start, end: Date.now() });
    return { joined: deps.map((d) => d.result).sort((a, b) => a.step.localeCompare(b.step)) };
  },
};
