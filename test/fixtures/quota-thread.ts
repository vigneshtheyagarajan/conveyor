// One database connection in its own thread, for the SQLite quota races in quota-races.test.ts.
// It opens its own SqliteStore on the shared file, waits at a barrier shared with the other
// threads, then enqueues as soon as all are there.
import { parentPort, workerData } from "node:worker_threads";
import { Conveyor } from "../../src/core/conveyor.js";
import { tenantId } from "../../src/core/tenant.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";

export interface QuotaOp {
  round: number;
  tenant: string;
  op: "enqueue" | "bulk" | "flow" | "retry";
  jobId?: string;
}

export interface QuotaResult {
  ok: boolean;
  error?: string;
  code?: string;
  start: number;
  end: number;
}

const { file, barrier, threads } = workerData as { file: string; barrier: SharedArrayBuffer; threads: number };
const arrived = new Int32Array(barrier);
const base = new Conveyor({ store: new SqliteStore(file) });
const now = () => performance.timeOrigin + performance.now();

parentPort!.postMessage("ready");
parentPort!.on("message", async (msg: QuotaOp | "close") => {
  if (msg === "close") {
    await base.system.close();
    parentPort!.close();
    return;
  }
  const c = base.sibling(tenantId(msg.tenant));
  await c.store.usage(0); // the tenant gate's check, before the barrier
  Atomics.add(arrived, 0, 1);
  while (Atomics.load(arrived, 0) < msg.round * threads) {
    /* spin */
  }
  const start = now();
  try {
    if (msg.op === "enqueue") await c.enqueue({ queue: "q", name: "x" });
    else if (msg.op === "bulk") await c.enqueueBulk([{ queue: "q", name: "x" }]);
    else if (msg.op === "flow") await c.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x" }] });
    else await c.retry(msg.jobId!);
    parentPort!.postMessage({ ok: true, start, end: now() } satisfies QuotaResult);
  } catch (err) {
    parentPort!.postMessage({ ok: false, error: String(err), code: (err as { code?: string }).code, start, end: now() } satisfies QuotaResult);
  }
});
