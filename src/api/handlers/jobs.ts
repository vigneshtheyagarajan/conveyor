import { MAX_GROUP_LENGTH } from "../../core/conveyor.js";
import { ValidationError } from "../../core/errors.js";
import type { DependencyInput, EnqueueRequest, JobState } from "../../core/types.js";
import { JOB_STATES } from "../../core/types.js";
import { parseBackoff } from "../../util/backoff.js";
import type { Json } from "../../util/json.js";
import { asObject, checkConcurrencyKey, int, str, strArray } from "../../util/validate.js";
import { actorOf, tenantOf, type RequestContext, type Router } from "../router.js";
import { explanationView, jobView, linkedJobView } from "../serialize.js";

/**
 * A deadline in a request body: `expireAfterMs` (an integer, 0: none) or `expiresAt` (an ISO-8601
 * time), as the API writes times. Conveyor checks the rest as for the library: not both, and an
 * absolute one later than now (and than the run time, for an enqueue).
 */
export function deadlineOf(o: Record<string, unknown>): { expireAfterMs?: number; expiresAt?: number } {
  const expiresAtRaw = str(o, "expiresAt");
  let expiresAt: number | undefined;
  if (expiresAtRaw !== undefined) {
    expiresAt = Date.parse(expiresAtRaw);
    if (Number.isNaN(expiresAt)) throw new ValidationError("expiresAt must be an ISO-8601 timestamp");
  }
  const expireAfterMs = int(o, "expireAfterMs", { min: 0 });
  return { ...(expireAfterMs !== undefined ? { expireAfterMs } : {}), ...(expiresAt !== undefined ? { expiresAt } : {}) };
}

export function parseEnqueue(raw: unknown): EnqueueRequest {
  const o = asObject(raw);
  let backoff;
  try {
    backoff = parseBackoff(o.backoff);
  } catch (err) {
    throw new ValidationError((err as Error).message);
  }
  const runAtRaw = str(o, "runAt");
  let runAt: number | undefined;
  if (runAtRaw) {
    runAt = Date.parse(runAtRaw);
    if (Number.isNaN(runAt)) throw new ValidationError("runAt must be an ISO-8601 timestamp");
  }
  return {
    queue: str(o, "queue", { required: true })!,
    name: str(o, "name", { required: true })!,
    payload: (o.payload ?? null) as Json,
    priority: int(o, "priority"),
    delayMs: int(o, "delayMs", { min: 0 }),
    runAt,
    maxAttempts: int(o, "maxAttempts", { min: 1, max: 100 }),
    timeoutMs: int(o, "timeoutMs", { min: 0 }),
    ...deadlineOf(o),
    uniqueKey: str(o, "uniqueKey", { max: 256 }),
    group: str(o, "group", { max: MAX_GROUP_LENGTH }),
    // A string (checked by Conveyor, as for every job: 1-256 characters, no NUL), or null for none.
    concurrencyKey: o.concurrencyKey === undefined ? undefined : (o.concurrencyKey as string | null),
    backoff,
    // Checked by Conveyor: ids or {jobId, onFailure}.
    dependsOn: (o.dependsOn ?? undefined) as DependencyInput[] | undefined,
    // Joins that batch (POST /v1/jobs only; Conveyor refuses it anywhere else).
    ...(o.batchId !== undefined ? { batchId: str(o, "batchId", { required: true, max: 256 })! } : {}),
    // Checked by Conveyor: at most MAX_LABELS labels, each a valid label (LABEL_PATTERN).
    requiredLabels: strArray(o, "requiredLabels"),
  };
}

/** `limit` from a query string: a positive integer, or undefined. */
export function limitParam(query: URLSearchParams): number | undefined {
  if (!query.has("limit")) return undefined;
  const limit = Number(query.get("limit"));
  if (!Number.isInteger(limit) || limit < 1) throw new ValidationError("limit must be a positive integer");
  return limit;
}

/**
 * The request's W3C `traceparent` header, for the jobs it enqueues (Conveyor keeps it only if it
 * is valid: an invalid one is ignored, not an error).
 */
export function traceparentOf(ctx: RequestContext): { traceparent?: string } {
  const h = ctx.req.headers.traceparent;
  const value = Array.isArray(h) ? h[0] : h;
  return value === undefined ? {} : { traceparent: value };
}

export function registerJobRoutes(router: Router): void {
  router.post(
    "/v1/jobs",
    async (ctx) => {
      const req = { ...parseEnqueue(ctx.body), ...traceparentOf(ctx) };
      const job = await tenantOf(ctx).conveyor.enqueue(req);
      return { status: 201, body: jobView(job) };
    },
    "jobs:write",
  );

  router.post(
    "/v1/jobs/bulk",
    async (ctx) => {
      const o = asObject(ctx.body);
      if (!Array.isArray(o.jobs)) throw new ValidationError("jobs must be an array");
      const trace = traceparentOf(ctx);
      const jobs = await tenantOf(ctx).conveyor.enqueueBulk(o.jobs.map((j) => ({ ...parseEnqueue(j), ...trace })));
      return { status: 201, body: { jobs: jobs.map(jobView) } };
    },
    "jobs:write",
  );

  router.get(
    "/v1/jobs",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const { query } = ctx;
      const state = query.get("state") ?? undefined;
      if (state && !JOB_STATES.includes(state as JobState)) throw new ValidationError(`unknown state ${state}`);
      const limit = limitParam(query);
      const filter = {
        queue: query.get("queue") ?? undefined,
        state: state as JobState | undefined,
        name: query.get("name") ?? undefined,
        scheduleId: query.get("scheduleId") ?? undefined,
        concurrencyKey: query.has("concurrencyKey") ? checkConcurrencyKey(query.get("concurrencyKey")) : undefined,
      };
      // The cursor is bound to the tenant, this list and these filters (see cursor.ts).
      const list = { list: "jobs", ...filter };
      const page = await conveyor.listJobs({ ...filter, cursor: cursors.take(query.get("cursor"), tenant, list), limit });
      return { body: { items: page.items.map(jobView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get("/v1/jobs/:id", async (ctx) => ({ body: jobView(await tenantOf(ctx).conveyor.getJob(ctx.params.id!)) }), "jobs:read");

  // Why the job hasn't started (or what it is doing): reasons in the order a claim checks them,
  // then notes (see core/explain.ts).
  router.get("/v1/jobs/:id/explain", async (ctx) => ({ body: explanationView(await tenantOf(ctx).conveyor.explainJob(ctx.params.id!)) }), "jobs:read");

  router.get(
    "/v1/jobs/:id/events",
    async (ctx) => ({ body: { items: await tenantOf(ctx).conveyor.jobEvents(ctx.params.id!) } }),
    "jobs:read",
  );

  // The job's dependencies with their results, as the job sees them (the same view as an
  // in-process handler's ctx.dependencies()). ?all=true also lists `ignore` dependencies that
  // failed.
  router.get(
    "/v1/jobs/:id/dependencies",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const { params, query } = ctx;
      const all = query.get("all");
      if (all !== null && all !== "true" && all !== "false") throw new ValidationError("all must be true or false");
      const list = { list: "dependencies", job: params.id!, all: all === "true" };
      const page = await conveyor.dependencyResultsPage(params.id!, {
        cursor: cursors.take(query.get("cursor"), tenant, list),
        limit: limitParam(query),
        all: all === "true",
      });
      return { body: { ...page, nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get(
    "/v1/jobs/:id/dependents",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const { params, query } = ctx;
      const list = { list: "dependents", job: params.id! };
      const page = await conveyor.dependents(params.id!, { cursor: cursors.take(query.get("cursor"), tenant, list), limit: limitParam(query) });
      return { body: { items: page.items.map(linkedJobView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.post(
    "/v1/jobs/:id/cancel",
    async (ctx) => ({ body: jobView(await tenantOf(ctx).conveyor.cancel(ctx.params.id!)) }),
    "jobs:write",
  );

  router.post(
    "/v1/jobs/:id/retry",
    async (ctx) => {
      // Optional: a new deadline, replacing the job's own (expireAfterMs 0: none). An expired job
      // whose absolute deadline has passed can only be retried with one.
      const o = ctx.body === undefined ? {} : asObject(ctx.body);
      return { body: jobView(await tenantOf(ctx).conveyor.retry(ctx.params.id!, deadlineOf(o), actorOf(ctx))) };
    },
    "jobs:write",
  );
}
