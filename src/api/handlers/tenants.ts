// Tenant administration (system tokens only: a tenant's token gets 403 here, and a system token
// gets 403 on every tenant route), a tenant's usage against its quotas, and the audit log.
// System tokens themselves are created by the CLI only.
import type { ConveyorConfig } from "../../core/config.js";
import { NotFoundError, ValidationError } from "../../core/errors.js";
import { DEFAULTED_QUOTAS, effectiveQuotas, isTenantId, JOB_LOG_CAP_NAMES, QUOTA_NAMES, tenantId, type DefaultedQuota, type QuotaDefaults, type Tenant, type TenantId, type TenantJobLogCaps, type TenantQuotas, type TenantStatus } from "../../core/tenant.js";
import type { RecordedEvent } from "../../core/events.js";
import type { AuditInput, Scope } from "../../core/types.js";
import type { SystemStore } from "../../storage/store.js";
import type { Clock } from "../../util/clock.js";
import { asObject, str, strArray } from "../../util/validate.js";
import { createToken } from "../auth.js";
import { SYSTEM_CURSORS, type CursorCodec } from "../cursor.js";
import { actorOf, tenantOf, type RequestContext, type Router } from "../router.js";
import { auditView, tenantView, tokenView } from "../serialize.js";
import { timeField } from "./admin.js";
import { limitParam } from "./jobs.js";

const STATUSES: TenantStatus[] = ["active", "suspended"];

/** A tenant id from the path: one that can't be a tenant's is simply not found. */
function pathTenant(raw: string | undefined): TenantId {
  if (!isTenantId(raw)) throw new NotFoundError(`tenant ${raw} not found`);
  return raw;
}

/** A `quotas` object: known names only, each a whole number from 0 or null (unlimited). */
function parseQuotas(raw: unknown): Partial<TenantQuotas> {
  const o = asObject(raw, "quotas");
  const out: Partial<TenantQuotas> = {};
  for (const [k, v] of Object.entries(o)) {
    if (!QUOTA_NAMES.includes(k as keyof TenantQuotas)) throw new ValidationError(`unknown quota ${k}; use ${QUOTA_NAMES.join(", ")}`);
    if (v !== null && !(typeof v === "number" && Number.isSafeInteger(v) && v >= 0)) {
      throw new ValidationError(`quotas.${k} must be a whole number from 0, or null (${DEFAULTED_QUOTAS.includes(k as DefaultedQuota) ? "the default" : "unlimited"})`);
    }
    out[k as keyof TenantQuotas] = v as number | null;
  }
  return out;
}

/**
 * A tenant's usage: its own quotas (null: unlimited, or for the defaulted quotas the deployment's
 * default), the limits that apply (its own, or the default), its counts against them, and the
 * retention the deployment applies to its rows (workerRetentionMs: how long a stale or left worker
 * is kept; 0: forever).
 */
function usageView(
  tenant: Tenant,
  usage: Awaited<ReturnType<SystemStore["tenantUsage"]>>,
  config: Pick<ConveyorConfig, "workerRetentionMs">,
  defaults: QuotaDefaults,
) {
  return { tenantId: tenant.id, quotas: tenant.quotas, limits: effectiveQuotas(tenant.quotas, defaults), usage, retention: { workerRetentionMs: config.workerRetentionMs } };
}


/**
 * A `jobLogCaps` object: known names only, each a whole number of bytes or null (back to the
 * server's setting). Ranges and order are checked by the store, together with the caps kept.
 */
function parseJobLogCaps(raw: unknown): Partial<TenantJobLogCaps> {
  const o = asObject(raw, "jobLogCaps");
  const out: Partial<TenantJobLogCaps> = {};
  for (const [k, v] of Object.entries(o)) {
    if (!JOB_LOG_CAP_NAMES.includes(k as keyof TenantJobLogCaps)) throw new ValidationError(`unknown job log cap ${k}; use ${JOB_LOG_CAP_NAMES.join(", ")}`);
    if (v !== null && !(typeof v === "number" && Number.isSafeInteger(v) && v >= 1)) throw new ValidationError(`jobLogCaps.${k} must be a whole number from 1, or null (the server's setting)`);
    out[k as keyof TenantJobLogCaps] = v as number | null;
  }
  return out;
}

export function registerTenantRoutes(router: Router, system: SystemStore, clock: Clock, cursors: CursorCodec, config: Pick<ConveyorConfig, "workerRetentionMs">, defaults: QuotaDefaults = {}, publish: (events: RecordedEvent[]) => void = () => {}): void {
  const get = async (id: TenantId) => {
    const t = await system.getTenant(id);
    if (!t) throw new NotFoundError(`tenant ${id} not found`);
    return t;
  };
  const audit = (ctx: RequestContext, action: AuditInput["action"], targetId: string, at: number): AuditInput => ({ actor: actorOf(ctx), action, targetId, at });

  router.get("/v1/tenants", async () => ({ body: { items: (await system.listTenants()).map(tenantView) } }), "system");

  router.post(
    "/v1/tenants",
    async (ctx) => {
      const o = asObject(ctx.body);
      const id = tenantId(str(o, "id", { required: true, max: 63 })!);
      const name = str(o, "name", { max: 200 }) ?? id;
      const quotas = o.quotas === undefined ? {} : parseQuotas(o.quotas);
      const jobLogCaps = o.jobLogCaps === undefined ? {} : parseJobLogCaps(o.jobLogCaps);
      const now = clock.now();
      await system.insertTenant({ id, name, status: "active", createdAt: now, updatedAt: now, quotas, jobLogCaps }, audit(ctx, "tenant.create", id, now));
      return { status: 201, body: tenantView(await get(id)) };
    },
    "system",
  );

  router.get("/v1/tenants/:id", async ({ params }) => ({ body: tenantView(await get(pathTenant(params.id))) }), "system");

  // Suspend or resume ({"status": "suspended" | "active"}), and/or change quotas ({"quotas": {...}};
  // null clears one), and/or the tenant's own job log caps ({"jobLogCaps": {...}}; null: back to the
  // server's setting). Each change is audited, in its own transaction. The caps go first: they are
  // checked against those kept, and a refusal leaves everything as it was. A change of the caps
  // records tenant.log_caps.
  router.patch(
    "/v1/tenants/:id",
    async (ctx) => {
      const id = pathTenant(ctx.params.id);
      const o = asObject(ctx.body);
      const status = str(o, "status") as TenantStatus | undefined;
      if (status !== undefined && !STATUSES.includes(status)) throw new ValidationError(`status must be one of ${STATUSES.join(", ")}`);
      const quotas = o.quotas === undefined ? undefined : parseQuotas(o.quotas);
      const jobLogCaps = o.jobLogCaps === undefined ? undefined : parseJobLogCaps(o.jobLogCaps);
      if (status === undefined && quotas === undefined && jobLogCaps === undefined) throw new ValidationError("nothing to change: give status, quotas and/or jobLogCaps");
      const current = await get(id);
      const now = clock.now();
      let updated: Tenant | undefined = current;
      if (jobLogCaps !== undefined) {
        const res = await system.setTenantJobLogCaps(id, jobLogCaps, now, audit(ctx, "tenant.log_caps", id, now));
        if (!res) throw new NotFoundError(`tenant ${id} not found`);
        publish(res.events);
        updated = res.tenant;
      }
      const entries: AuditInput[] = [];
      if (status !== undefined && status !== current.status) entries.push(audit(ctx, status === "suspended" ? "tenant.suspend" : "tenant.resume", id, now));
      if (quotas !== undefined) entries.push(audit(ctx, "tenant.quota", id, now));
      if (status !== undefined || quotas !== undefined) updated = await system.updateTenant(id, { status, quotas }, now, entries);
      if (!updated) throw new NotFoundError(`tenant ${id} not found`);
      return { body: tenantView(updated) };
    },
    "system",
  );

  // A token for a tenant (its first admin token, typically). Refused (403) for a suspended tenant.
  router.post(
    "/v1/tenants/:id/tokens",
    async (ctx) => {
      const tenant = await get(pathTenant(ctx.params.id));
      const o = asObject(ctx.body);
      const scopes = (strArray(o, "scopes") ?? []) as Scope[];
      const { token, secret } = await createToken(system.forTenant(tenant.id), str(o, "name", { required: true, max: 100 })!, scopes, clock.now(), {
        expiresAt: timeField(o, "expiresAt"),
        actor: actorOf(ctx),
      });
      return { status: 201, body: { ...tokenView(token), tenantId: token.tenantId, secret } };
    },
    "system",
  );

  // Any tenant's usage against its quotas, whatever its status.
  router.get(
    "/v1/tenants/:id/usage",
    async ({ params }) => {
      const tenant = await get(pathTenant(params.id));
      return { body: usageView(tenant, await system.tenantUsage(tenant.id, clock.now()), config, defaults) };
    },
    "system",
  );

  // The caller's own tenant's usage against its quotas.
  router.get(
    "/v1/usage",
    async (ctx) => {
      const { id, conveyor } = tenantOf(ctx);
      return { body: usageView(await get(id), await conveyor.store.usage(clock.now()), config, defaults) };
    },
    "jobs:read",
  );

  // The audit log, newest first: a tenant's admin token sees its own tenant's only (no parameter
  // changes that); a system token sees every tenant's, or one's with ?tenant=.
  router.get(
    "/v1/audit",
    async (ctx) => {
      const { query } = ctx;
      const limit = limitParam(query);
      if (ctx.principal?.kind === "system") {
        const raw = query.get("tenant") ?? undefined;
        if (raw !== undefined && !isTenantId(raw)) throw new ValidationError(`invalid tenant id ${JSON.stringify(raw)}`);
        const list = { list: "audit", tenant: raw };
        const page = await system.listAudit({ tenantId: raw as TenantId | undefined, cursor: cursors.take(query.get("cursor"), SYSTEM_CURSORS, list), limit });
        return { body: { items: page.items.map(auditView), nextCursor: cursors.next(SYSTEM_CURSORS, list, page.nextCursor) } };
      }
      const { id, conveyor } = tenantOf(ctx);
      const list = { list: "audit" };
      const page = await conveyor.store.listAudit({ cursor: cursors.take(query.get("cursor"), id, list), limit });
      return { body: { items: page.items.map(auditView), nextCursor: cursors.next(id, list, page.nextCursor) } };
    },
    "admin|system",
  );
}
