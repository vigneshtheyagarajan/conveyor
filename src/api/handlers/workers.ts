import { dependencySummary, isVisibleToDependent } from "../../core/dependencies.js";
import { ValidationError } from "../../core/errors.js";
import { JOB_LOG_MAX_BATCH, parseJobLogLineJson } from "../../core/job-logs.js";
import type { Json } from "../../util/json.js";
import { WORKER_STATES, type WorkerStatus } from "../../core/types.js";
import { asObject, bool, claimQueues, int, MAX_WORKER_ID, str, strArray } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { jobView, workerView } from "../serialize.js";
import { limitParam } from "./jobs.js";

// Lease protocol over HTTP so workers written in any language can process jobs, and the worker
// registry: a worker registers (POST /v1/workers), heartbeats (learning from the answer whether it
// is draining), and claims with the id it registered under (POST /v1/leases: a draining, stale or
// left worker gets nothing). An operator lists, inspects, drains and resumes workers, and lists
// the jobs no active worker can run.
export function registerWorkerRoutes(router: Router): void {
  router.post(
    "/v1/workers",
    async (ctx) => {
      const o = asObject(ctx.body);
      if (o.queues === undefined || o.queues === null) throw new ValidationError("queues is required");
      const worker = await tenantOf(ctx).conveyor.registerWorker({
        id: str(o, "id", { required: true, max: MAX_WORKER_ID })!,
        labels: strArray(o, "labels") ?? [],
        queues: claimQueues(o.queues),
        name: str(o, "name") ?? null,
        version: str(o, "version") ?? null,
        host: str(o, "host") ?? null,
        concurrency: int(o, "concurrency", { min: 1, max: 10_000 }) ?? null,
      }, actorOf(ctx));
      return { status: 201, body: workerView(worker) };
    },
    "workers",
  );

  // 200 with the worker (state "draining": finish what you run, claim no more); 404 for a worker
  // that isn't registered and 409 for one that is stale or has left: register again.
  router.post("/v1/workers/:id/heartbeat", async (ctx) => ({ body: workerView(await tenantOf(ctx).conveyor.heartbeatWorker(ctx.params.id!)) }), "workers");

  // A page of workers by id. With a label filter a page can have fewer items than asked for (even
  // none) and still a nextCursor: each call examines a bounded number of workers (findWorkers).
  router.get(
    "/v1/workers",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const { query } = ctx;
      const state = query.get("state") ?? undefined;
      if (state !== undefined && !WORKER_STATES.includes(state as WorkerStatus)) throw new ValidationError(`unknown state ${state}; use one of ${WORKER_STATES.join(", ")}`);
      const filter = { state: state as WorkerStatus | undefined, label: query.get("label") ?? undefined };
      const list = { list: "workers", ...filter };
      const page = await conveyor.listWorkers({ ...filter, cursor: cursors.take(query.get("cursor"), tenant, list), limit: limitParam(query) });
      return { body: { items: page.items.map(workerView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get(
    "/v1/workers/:id",
    async (ctx) => {
      const { conveyor } = tenantOf(ctx);
      const worker = await conveyor.getWorker(ctx.params.id!);
      return { body: { ...workerView(worker), running: (await conveyor.workerJobs(worker.id)).map(jobView) } };
    },
    "jobs:read",
  );

  router.post(
    "/v1/workers/:id/drain",
    async (ctx) => {
      const o = ctx.body === undefined || ctx.body === null ? {} : asObject(ctx.body);
      const timeoutMs = int(o, "timeoutMs", { min: 0 });
      const deadlineRaw = str(o, "deadline");
      let deadline: number | undefined;
      if (deadlineRaw !== undefined) {
        deadline = Date.parse(deadlineRaw);
        if (Number.isNaN(deadline)) throw new ValidationError("deadline must be an ISO-8601 timestamp");
      }
      return { body: workerView(await tenantOf(ctx).conveyor.drainWorker(ctx.params.id!, { timeoutMs, deadline }, actorOf(ctx))) };
    },
    "admin",
  );

  router.post("/v1/workers/:id/resume", async (ctx) => ({ body: workerView(await tenantOf(ctx).conveyor.resumeWorker(ctx.params.id!, actorOf(ctx))) }), "admin");

  // Waiting jobs whose labels no active worker has. A page can have fewer items than asked for and
  // still a nextCursor: each call examines a bounded number of labelled jobs.
  router.get(
    "/v1/unroutable-jobs",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const list = { list: "unroutable-jobs" };
      const page = await conveyor.listUnroutableJobs({ cursor: cursors.take(ctx.query.get("cursor"), tenant, list), limit: limitParam(ctx.query) });
      return { body: { items: page.items.map(jobView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.post(
    "/v1/leases",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const o = asObject(ctx.body);
      if (o.queues === undefined || o.queues === null) throw new ValidationError("queues is required");
      const queues = claimQueues(o.queues);
      const workerId = str(o, "workerId", { required: true, max: 200 })!;
      const lease = await broker.claim(queues, workerId);
      if (!lease) return { status: 204 };
      // What the job will see of its dependencies, without results: fetch those from
      // GET /v1/jobs/:id/dependencies.
      const dependencies = (await broker.conveyor.dependencyResults(lease.job)).filter(isVisibleToDependent).map(dependencySummary);
      return {
        status: 201,
        body: {
          job: jobView(lease.job),
          tenantId: lease.job.tenantId,
          leaseToken: lease.token,
          leaseExpiresAt: new Date(lease.expiresAt).toISOString(),
          dependencies,
          // The caps the job's log lines are held to (the tenant's own where set): a worker cuts
          // long messages to maxLineBytes rather than lose them (docs/job-logs.md).
          jobLogCaps: await broker.jobLogCaps(),
        },
      };
    },
    "workers",
  );

  router.post(
    "/v1/jobs/:id/heartbeat",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const { params, body } = ctx;
      const o = asObject(body);
      const expiresAt = await broker.heartbeat(params.id!, str(o, "leaseToken", { required: true })!);
      return { body: { leaseExpiresAt: new Date(expiresAt).toISOString() } };
    },
    "workers",
  );

  // Log lines of the run holding the lease (docs/job-logs.md, "Writing from an HTTP worker"):
  // the same append, caps and checks as an in-process worker's ctx.log, at most JOB_LOG_MAX_BATCH
  // lines a request and jobLogAppendsPerSecond requests a second per tenant (429 past it). A lost
  // lease is 409 and stores nothing; an unknown job, or another tenant's, 404.
  router.post(
    "/v1/jobs/:id/logs",
    async (ctx) => {
      const { broker, limits } = tenantOf(ctx);
      limits.logAppends.take();
      const { params, body } = ctx;
      const o = asObject(body);
      const token = str(o, "leaseToken", { required: true })!;
      if (!Array.isArray(o.lines)) throw new ValidationError("lines must be an array");
      if (o.lines.length > JOB_LOG_MAX_BATCH) throw new ValidationError(`at most ${JOB_LOG_MAX_BATCH} log lines at a time, got ${o.lines.length}`);
      const now = broker.conveyor.clock.now();
      const lines = o.lines.map((raw, i) => parseJobLogLineJson(raw, i, now));
      // Checked by the store's append, as every caller's (null is not "absent" there either).
      const droppedBefore = (o.droppedBefore === undefined ? 0 : o.droppedBefore) as number;
      const res = await broker.appendLogs(params.id!, token, lines, droppedBefore);
      return { body: { attempt: res.attempt, stored: res.stored, dropped: res.dropped } };
    },
    "workers",
  );

  router.post(
    "/v1/jobs/:id/progress",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const { params, body } = ctx;
      const o = asObject(body);
      const progress = o.progress;
      if (typeof progress !== "number") throw new ValidationError("progress must be a number");
      await broker.progress(params.id!, str(o, "leaseToken", { required: true })!, progress);
      return { status: 204 };
    },
    "workers",
  );

  router.post(
    "/v1/jobs/:id/complete",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const { params, body } = ctx;
      const o = asObject(body);
      const job = await broker.complete(params.id!, str(o, "leaseToken", { required: true })!, (o.result ?? null) as Json);
      return { body: jobView(job) };
    },
    "workers",
  );

  router.post(
    "/v1/jobs/:id/fail",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const { params, body } = ctx;
      const o = asObject(body);
      const job = await broker.fail(params.id!, str(o, "leaseToken", { required: true })!, str(o, "error") ?? "failed", {
        unrecoverable: bool(o, "unrecoverable"),
        retryInMs: int(o, "retryInMs", { min: 0 }),
      });
      return { body: jobView(job) };
    },
    "workers",
  );

  router.post(
    "/v1/jobs/:id/release",
    async (ctx) => {
      const { broker } = tenantOf(ctx);
      const { params, body } = ctx;
      const o = asObject(body);
      await broker.release(params.id!, str(o, "leaseToken", { required: true })!);
      return { status: 204 };
    },
    "workers",
  );
}
