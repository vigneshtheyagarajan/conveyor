// Batches over HTTP: create (with jobs, or open for jobs to join through POST /v1/jobs with a
// batchId), read, list, list a batch's jobs, close, cancel and retry. Every route works in the
// token's tenant: a batch of another tenant is a 404, exactly like one that doesn't exist.
import { ValidationError } from "../../core/errors.js";
import { BATCH_STATES, type BatchRequest, type BatchState } from "../../core/types.js";
import type { Json } from "../../util/json.js";
import { asObject, bool, str } from "../../util/validate.js";
import { actorOf, tenantOf, type Router } from "../router.js";
import { batchView, jobView } from "../serialize.js";
import { limitParam, parseEnqueue, traceparentOf } from "./jobs.js";

/** A POST /v1/batches body: name, metadata, jobs (enqueue requests), open, callback. */
function parseBatch(raw: unknown): BatchRequest {
  const o = asObject(raw);
  if (o.jobs !== undefined && !Array.isArray(o.jobs)) throw new ValidationError("jobs must be an array");
  const jobs = (o.jobs as unknown[] | undefined)?.map((j, i) => {
    try {
      const req = parseEnqueue(j);
      if ((j as { batchId?: unknown }).batchId !== undefined) throw new ValidationError("batchId can't be given here: the jobs join the batch being created");
      return req;
    } catch (err) {
      if (err instanceof ValidationError) throw new ValidationError(`jobs[${i}]: ${err.message}`);
      throw err;
    }
  });
  let callback: BatchRequest["callback"];
  if (o.callback !== undefined && o.callback !== null) {
    const c = asObject(o.callback, "callback");
    callback = { queue: str(c, "queue", { required: true })!, name: str(c, "name", { required: true })!, data: c.data as { [key: string]: Json } | undefined };
  }
  return {
    ...(o.name !== undefined ? { name: str(o, "name", { max: 256 })! } : {}),
    ...(o.metadata !== undefined ? { metadata: o.metadata as Json } : {}),
    ...(jobs ? { jobs } : {}),
    ...(o.open !== undefined ? { open: bool(o, "open") } : {}),
    ...(callback ? { callback } : {}),
  };
}

export function registerBatchRoutes(router: Router): void {
  router.post(
    "/v1/batches",
    async (ctx) => {
      const req = parseBatch(ctx.body);
      const trace = traceparentOf(ctx);
      const { batch, jobs } = await tenantOf(ctx).conveyor.createBatch({ ...req, jobs: req.jobs?.map((j) => ({ ...j, ...trace })) }, actorOf(ctx));
      return { status: 201, body: { batch: batchView(batch), jobs: jobs.map(jobView) } };
    },
    "jobs:write",
  );

  router.get(
    "/v1/batches",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const state = ctx.query.get("state") ?? undefined;
      if (state !== undefined && !BATCH_STATES.includes(state as BatchState)) throw new ValidationError(`unknown state ${state} (one of ${BATCH_STATES.join(", ")})`);
      // The cursor is bound to the tenant, this list and its filter (see cursor.ts).
      const list = { list: "batches", state };
      const page = await conveyor.listBatches({ state: state as BatchState | undefined, cursor: cursors.take(ctx.query.get("cursor"), tenant, list), limit: limitParam(ctx.query) });
      return { body: { items: page.items.map(batchView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.get("/v1/batches/:id", async (ctx) => ({ body: batchView(await tenantOf(ctx).conveyor.getBatch(ctx.params.id!)) }), "jobs:read");

  router.get(
    "/v1/batches/:id/jobs",
    async (ctx) => {
      const { conveyor, cursors, id: tenant } = tenantOf(ctx);
      const list = { list: "batch-jobs", batch: ctx.params.id! };
      const page = await conveyor.listBatchJobs(ctx.params.id!, { cursor: cursors.take(ctx.query.get("cursor"), tenant, list), limit: limitParam(ctx.query) });
      return { body: { items: page.items.map(jobView), nextCursor: cursors.next(tenant, list, page.nextCursor) } };
    },
    "jobs:read",
  );

  router.post("/v1/batches/:id/close", async (ctx) => ({ body: batchView(await tenantOf(ctx).conveyor.closeBatch(ctx.params.id!, actorOf(ctx))) }), "jobs:write");

  router.post("/v1/batches/:id/cancel", async (ctx) => ({ body: batchView(await tenantOf(ctx).conveyor.cancelBatch(ctx.params.id!, actorOf(ctx))) }), "jobs:write");

  router.post("/v1/batches/:id/retry", async (ctx) => ({ body: batchView(await tenantOf(ctx).conveyor.retryBatch(ctx.params.id!, actorOf(ctx))) }), "jobs:write");
}
