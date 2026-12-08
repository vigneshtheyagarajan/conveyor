// A worker in plain JavaScript that talks to `conveyor serve` over HTTP.
//   CONVEYOR_URL=http://127.0.0.1:7420 CONVEYOR_TOKEN=... node examples/http-worker.mjs
// The API always needs a token: `conveyor token-create worker --scopes workers,jobs:read`.
// (In TypeScript or JavaScript on Node, `new Worker(new HttpLeaseSource({ url, token }), ...)` from
// this package does all of this, with the same handlers and ctx.log as an in-process worker.)
const base = process.env.CONVEYOR_URL ?? "http://127.0.0.1:7420";
const headers = { "content-type": "application/json" };
if (process.env.CONVEYOR_TOKEN) headers.authorization = `Bearer ${process.env.CONVEYOR_TOKEN}`;
const workerId = `http-worker-${process.pid}`;

async function call(path, body) {
  const res = await fetch(base + path, { method: "POST", headers, body: JSON.stringify(body) });
  if (res.status === 204) return null;
  const data = await res.json();
  if (!res.ok) throw new Error(`${path}: ${res.status} ${JSON.stringify(data)}`);
  return data;
}

for (;;) {
  const lease = await call("/v1/leases", { queues: ["default"], workerId });
  if (!lease) {
    await new Promise((r) => setTimeout(r, 1000));
    continue;
  }
  const { job, leaseToken, dependencies } = lease;
  console.log("processing", job.id, job.name);
  // The job's own log, read with GET /v1/jobs/:id/logs or `conveyor logs <id>`. Lines longer than
  // lease.jobLogCaps.maxLineBytes (as counted: text, fields and 64 bytes) are dropped and counted.
  await call(`/v1/jobs/${job.id}/logs`, { leaseToken, lines: [{ level: "info", message: "picked up", fields: { worker: workerId } }] });
  if (dependencies.length > 0) {
    // The lease lists the dependencies (id, key, name, state); their results come from here.
    // A token needs the jobs:read scope as well as workers for this call.
    const results = [];
    for (let cursor = ""; ; ) {
      const res = await fetch(`${base}/v1/jobs/${job.id}/dependencies?limit=500${cursor && `&cursor=${cursor}`}`, { headers });
      const page = await res.json();
      results.push(...page.items);
      if (!page.nextCursor) break;
      cursor = page.nextCursor;
    }
    console.log("dependencies", results.map((d) => [d.key ?? d.id, d.state, d.result]));
  }
  try {
    await call(`/v1/jobs/${job.id}/complete`, { leaseToken, result: { handledBy: workerId } });
  } catch (err) {
    await call(`/v1/jobs/${job.id}/fail`, { leaseToken, error: String(err) });
  }
}
