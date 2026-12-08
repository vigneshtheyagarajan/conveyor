// One SQLite connection in its own thread, for rate-limit.test.ts: it opens its own SqliteStore on
// the shared file and, for each message, waits at a barrier shared with the other threads, then
// makes its claims as soon as all of them are there.
import { parentPort, workerData } from "node:worker_threads";
import { register } from "tsx/esm/api";

register();
const { SqliteStore } = await import("../../src/storage/sqlite-store.ts");
const { DEFAULT_TENANT } = await import("../../src/core/tenant.ts");

const { file, barrier, threads } = workerData;
const arrived = new Int32Array(barrier);
const store = new SqliteStore(file);
const view = store.forTenant(DEFAULT_TENANT);
const now = () => performance.timeOrigin + performance.now();

parentPort.postMessage("ready");
parentPort.on("message", async (msg) => {
  if (msg === "close") {
    await store.close();
    parentPort.close();
    return;
  }
  // Spin rather than Atomics.wait: every thread leaves the barrier within microseconds.
  Atomics.add(arrived, 0, 1);
  while (Atomics.load(arrived, 0) < msg.round * threads) {
    /* spin */
  }
  const start = now();
  const leased = [];
  for (let i = 0; i < msg.claims; i++) {
    const claim = { queues: [msg.queue], workerId: `w${msg.thread}.${i}`, leaseToken: `${msg.round}-${msg.thread}-${i}`, leaseExpiresAt: msg.at + 60_000, now: msg.at };
    const res = await view.claimNext(claim);
    if (res) leased.push(res.job.id);
  }
  parentPort.postMessage({ leased, start, end: now() });
});
