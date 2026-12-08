import { MAX_GROUP_LENGTH } from "../../core/conveyor.js";
import { ValidationError } from "../../core/errors.js";
import { parseJobLogFilters } from "../../core/job-logs.js";
import type { BulkAction, BulkFilter, DependencyInput, EnqueueRequest, JobFilter, JobState, TagMatch } from "../../core/types.js";
import { BULK_ACTIONS, JOB_STATES, MAX_BULK_BATCH, MAX_PREVIEW_SAMPLE, TAG_MATCHES } from "../../core/types.js";
import { parseBackoff } from "../../util/backoff.js";
import type { Json } from "../../util/json.js";
import { asObject, bool, checkConcurrencyKey, commaTags, int, isoTime, str, strArray } from "../../util/validate.js";
import { actorOf, tenantOf, type RequestContext, type Router } from "../router.js";
import { INVALID_CURSOR } from "../cursor.js";
import { explanationView, jobLogLineView, jobLogPrunedView, jobLogSummaryView, jobView, linkedJobView } from "../serialize.js";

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
    // Checked by Conveyor: the tag rules (docs/tags.md).
    tags: (o.tags ?? undefined) as string[] | undefined,
  };
}

/**
 * The tag and time filters of GET /v1/jobs: `tags` (a comma list; empty: none), `tagMatch`
 * (all, the default, or any), `createdFrom` and `createdBefore` (ISO-8601). The tags themselves
 * are checked by the store, with the rest of the filter.
 */
export function tagFilterParams(query: URLSearchParams): Pick<JobFilter, "tags" | "tagMatch" | "createdFrom" | "createdBefore"> {
  const tags = commaTags(query.get("tags"));
  const tagMatch = query.get("tagMatch") ?? undefined;
  if (tagMatch !== undefined && !TAG_MATCHES.includes(tagMatch as TagMatch)) throw new ValidationError('tagMatch must be "all" or "any"');
  return { tags, tagMatch: tagMatch as TagMatch | undefined, createdFrom: timeParam(query, "createdFrom"), createdBefore: timeParam(query, "createdBefore") };
}

function timeParam(query: URLSearchParams, name: string): number | undefined {
  return isoTime(query.get(name), name);
}

/**
 * What a list cursor is bound to for these filters (besides the other query fields): the set of
 * tags (sorted, without repeats: their order doesn't change what matches), the match mode when
 * there are tags (all by default), and the time range.
 */
export function tagFilterCursorFields(f: Pick<JobFilter, "tags" | "tagMatch" | "createdFrom" | "createdBefore">): Record<string, string | number | undefined> {
  const tags = f.tags && f.tags.length > 0 ? [...new Set(f.tags)].sort().join(",") : undefined;
  return { tags, tagMatch: tags === undefined ? undefined : (f.tagMatch ?? "all"), createdFrom: f.createdFrom, createdBefore: f.createdBefore };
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

/**
 * A bulk action's filter from a JSON body: the filters of GET /v1/jobs, by the same names (`tags`
 * an array of tags; `createdFrom` and `createdBefore` ISO-8601). The tags and the rest are
 * checked by the store, as for a listing.
 */
export function bulkFilterBody(o: Record<string, unknown>): BulkFilter {
  const state = str(o, "state");
  if (state !== undefined && !JOB_STATES.includes(state as JobState)) throw new ValidationError(`unknown state ${state}`);
  const tagMatch = str(o, "tagMatch");
  if (tagMatch !== undefined && !TAG_MATCHES.includes(tagMatch as TagMatch)) throw new ValidationError('tagMatch must be "all" or "any"');
  return {
    queue: str(o, "queue"),
    state: state as JobState | undefined,
    name: str(o, "name"),
    scheduleId: str(o, "scheduleId"),
    tags: (o.tags ?? undefined) as string[] | undefined,
    tagMatch: tagMatch as TagMatch | undefined,
    createdFrom: isoTime(str(o, "createdFrom"), "createdFrom"),
    createdBefore: isoTime(str(o, "createdBefore"), "createdBefore"),
  };
}

/** Where a bulk action's next call starts, when that is the newest job: a cursor must hold a position. */
const FROM_THE_START = "*";

/**
 * Preview and execute of bulk actions (docs/tags.md, "Bulk actions"). Execute's `nextCursor` is
 * signed like a list's, and bound to the tenant, the action, the filter (tags as a set) and `all`.
 */
export function registerBulkRoutes(router: Router): void {
  router.post(
    "/v1/bulk/preview",
    async (ctx) => {
      const o = asObject(ctx.body);
      const action = str(o, "action");
      if (action !== undefined && !BULK_ACTIONS.includes(action as BulkAction)) throw new ValidationError(`action must be one of ${BULK_ACTIONS.join(", ")}`);
      const sample = int(o, "sample", { min: 0, max: MAX_PREVIEW_SAMPLE });
      const found = await tenantOf(ctx).conveyor.previewBulk(bulkFilterBody(o), { action: action as BulkAction | undefined, sample });
      return { body: { count: found.count, more: found.more, cap: found.cap, sample: found.sample.map(jobView) } };
    },
    "jobs:read",
  );

  for (const action of BULK_ACTIONS) {
    router.post(
      `/v1/bulk/${action}`,
      async (ctx) => {
        const { conveyor, cursors, id: tenant } = tenantOf(ctx);
        const o = asObject(ctx.body);
        const filter = bulkFilterBody(o);
        const limit = int(o, "limit", { min: 1, max: MAX_BULK_BATCH });
        const all = bool(o, "all") === true;
        const binding = {
          list: `bulk:${action}`,
          queue: filter.queue,
          state: filter.state,
          name: filter.name,
          scheduleId: filter.scheduleId,
          ...tagFilterCursorFields(filter),
          all,
        };
        const position = cursors.take(str(o, "cursor") ?? null, tenant, binding);
        const res = await conveyor.bulk(action, filter, { limit, cursor: position === FROM_THE_START ? undefined : position, all }, actorOf(ctx));
        return {
          body: {
            id: res.id,
            action: res.action,
            changed: res.changed,
            dependents: res.dependents,
            skipped: res.skipped,
            stoppedBy: res.stoppedBy,
            more: res.more,
            nextCursor: res.more ? cursors.encode(tenant, binding, res.cursor ?? FROM_THE_START) : null,
          },
        };
      },
      // Deleting is for good (a job and its history), and has no single-job route: admins only.
      action === "delete" ? "admin" : "jobs:write",
    );
  }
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
      const tagFilter = tagFilterParams(query);
      const filter = {
        queue: query.get("queue") ?? undefined,
        state: state as JobState | undefined,
        name: query.get("name") ?? undefined,
        scheduleId: query.get("scheduleId") ?? undefined,
        concurrencyKey: query.has("concurrencyKey") ? checkConcurrencyKey(query.get("concurrencyKey")) : undefined,
      };
      // The cursor is bound to the tenant, this list and these filters (see cursor.ts). A filter
      // left out is left out of the binding, so cursors without tag or time filters are unchanged.
      const list = { list: "jobs", ...filter, ...tagFilterCursorFields(tagFilter) };
      const page = await conveyor.listJobs({ ...filter, ...tagFilter, cursor: cursors.take(query.get("cursor"), tenant, list), limit });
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
    async (ctx) => {
      // Optional: a new deadline, replacing the job's own (expireAfterMs 0: none). An expired job
      // whose absolute deadline has passed can only be retried with one.
      const o = ctx.body === undefined ? {} : asObject(ctx.body);
      return { body: jobView(await tenantOf(ctx).conveyor.retry(ctx.params.id!, deadlineOf(o), actorOf(ctx))) };
    },
    "jobs:write",
  );
}
