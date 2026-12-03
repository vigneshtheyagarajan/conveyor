// An HTTP worker for one tenant (its token), for the multi-process isolation test: leases jobs
// from CONVEYOR_QUEUES and completes each with a result naming this worker. Runs until SIGTERM.
const base = process.env.CONVEYOR_URL;
const headers = { "content-type": "application/json", authorization: `Bearer ${process.env.CONVEYOR_TOKEN}` };
const workerId = `${process.env.WORKER_LABEL}-${process.pid}`;
const queues = (process.env.CONVEYOR_QUEUES ?? "emails").split(",");
let stopping = false;
process.on("SIGTERM", () => (stopping = true));

async function call(path, body) {
  const res = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  if (res.status === 204) return null;
  const data = await res.json();
  if (!res.ok) throw new Error(`${path}: ${res.status} ${JSON.stringify(data)}`);
  return data;
}

process.stdout.write("ready\n");
while (!stopping) {
  let lease;
  try {
    lease = await call("/v1/leases", { queues, workerId });
  } catch (err) {
    process.stderr.write(`lease failed: ${err}\n`);
    await new Promise((r) => setTimeout(r, 200));
    continue;
  }
  if (!lease) {
    await new Promise((r) => setTimeout(r, 50));
    continue;
  }
  await new Promise((r) => setTimeout(r, 15)); // the work
  await call(`/v1/jobs/${lease.job.id}/complete`, { leaseToken: lease.leaseToken, result: { worker: process.env.WORKER_LABEL, workerId } });
}
process.exit(0);
