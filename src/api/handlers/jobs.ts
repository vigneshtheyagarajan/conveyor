import { ValidationError } from "../../core/errors.js";
import { parseJobLogFilters } from "../../core/job-logs.js";
import type { DependencyInput, EnqueueRequest, JobState } from "../../core/types.js";
import { JOB_STATES } from "../../core/types.js";
import { parseBackoff } from "../../util/backoff.js";
import type { Json } from "../../util/json.js";
import { asObject, int, str } from "../../util/validate.js";
import { tenantOf, type RequestContext, type Router } from "../router.js";
import { jobLogLineView, jobLogPrunedView, jobLogSummaryView, jobView, linkedJobView } from "../serialize.js";
import { INVALID_CURSOR } from "../cursor.js";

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
    uniqueKey: str(o, "uniqueKey", { max: 256 }),
    backoff,
    // Checked by Conveyor: ids or {jobId, onFailure}.
    dependsOn: (o.dependsOn ?? undefined) as DependencyInput[] | undefined,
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
      };
      // The cursor is bound to the tenant, this list and these filters (see cursor.ts).
      const list = { list: "jobs", ...filter };
      const page = await conveyor.listJobs({ ...filter, cursor: cursors.take(query.get("cursor"), tenant, list), limit });
      return { body: { items: page.items.map(jobView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get("/v1/jobs/:id", async (ctx) => ({ body: jobView(await tenantOf(ctx).conveyor.getJob(ctx.params.id!)) }), "jobs:read");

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

  // The job's log (docs/job-logs.md, "Reading over HTTP"), a page at a time by its line number.
  // The cursor is bound to the tenant, the job and the filters, like every list's, and always
  // given: it is where to go on from, even when this page is empty, so a client can follow a
  // running job's log with it. `complete` says that nothing more can come.
  router.get(
    "/v1/jobs/:id/logs",
    async (ctx) => {
      const { conveyor, cursors, id: tenant, limits } = tenantOf(ctx);
      limits.logReads.take();
      const { params, query } = ctx;
      // The CLI's parser too: both take and refuse the same filters.
      const { attempt, minLevel, limit } = parseJobLogFilters({ attempt: query.get("attempt"), minLevel: query.get("minLevel"), limit: query.get("limit") });
      const list = { list: "job-logs", job: params.id!, attempt, minLevel };
      const position = cursors.take(query.get("cursor"), tenant, list);
      if (position !== undefined && !/^[0-9]{1,15}$/.test(position)) throw new ValidationError(INVALID_CURSOR);
      const after = position === undefined ? 0 : Number(position);
      const { job, page, complete, pruned } = await conveyor.jobLogs(params.id!, { after, limit, attempt, minLevel });
      const last = page.items.at(-1)?.seq ?? after;
      return {
        body: { items: page.items.map(jobLogLineView), nextCursor: cursors.encode(tenant, list, String(last)), complete, jobState: job.state, pruned: jobLogPrunedView(pruned) },
      };
    },
    "jobs:read",
  );

  // Counts, dropped lines, bytes against each cap and the first and last line's times, from the
  // log's counters: no line is read but the first and the last.
  router.get(
    "/v1/jobs/:id/logs/summary",
    async (ctx) => {
      const { conveyor, broker, limits } = tenantOf(ctx);
      limits.logReads.take();
      const { job, summary } = await conveyor.jobLogSummary(ctx.params.id!);
      // The caps the tenant's lines are held to: its own where it set them (cached 2 s).
      return { body: jobLogSummaryView(job, summary, await broker.jobLogCaps()) };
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
    async (ctx) => ({ body: jobView(await tenantOf(ctx).conveyor.retry(ctx.params.id!)) }),
    "jobs:write",
  );
}
