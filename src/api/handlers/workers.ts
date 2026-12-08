import { dependencySummary, isVisibleToDependent } from "../../core/dependencies.js";
import { ValidationError } from "../../core/errors.js";
import { JOB_LOG_MAX_BATCH, parseJobLogLineJson } from "../../core/job-logs.js";
import type { Json } from "../../util/json.js";
import { asObject, bool, claimQueues, int, str } from "../../util/validate.js";
import { tenantOf, type Router } from "../router.js";
import { jobView } from "../serialize.js";

// Lease protocol over HTTP so workers written in any language can process jobs
export function registerWorkerRoutes(router: Router): void {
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
