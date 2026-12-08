// The SQL audit (scripts/sql-audit.ts): every statement in both stores keeps to one tenant or has
// an explicit reason not to, docs/sql-audit.md is the audit's current output, and the audit
// itself notices the mistakes it is there for (checked here on altered copies of the sources).
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { audit, EXEMPTIONS, problems, readSources, renderReport, REPORT_PATH, type Backend } from "../../scripts/sql-audit.js";

const sources = readSources();
const result = audit(sources);

/** The sources with one replacement (which must match exactly once). */
function altered(backend: Backend, from: string, to: string): Record<Backend, string> {
  const src = sources[backend];
  expect(src.split(from).length - 1, `"${from}" in the ${backend} store`).toBe(1);
  return { ...sources, [backend]: src.replace(from, to) };
}

describe("SQL audit of the stores", () => {
  it("finds no gap, no stale exemption and no SQL it can't place", () => {
    expect(problems(result)).toEqual([]);
  });

  it("docs/sql-audit.md is up to date (npm run audit:sql)", () => {
    expect(readFileSync(REPORT_PATH, "utf8")).toBe(renderReport(result));
  });

  it("sees both stores' statements, and no tenant view's statement is exempt", () => {
    for (const backend of ["sqlite", "postgres"] as const) expect(result.statements.filter((s) => s.backend === backend).length).toBeGreaterThan(90);
    const views = result.statements.filter((s) => s.cls.endsWith("TenantStore"));
    expect(views.length).toBeGreaterThan(130);
    expect(views.filter((s) => !["tenant", "parent", "lock-key"].includes(s.verdict)).map((s) => `${s.backend} ${s.id}: ${s.verdict}`)).toEqual([]);
  });

  it("exemptions are only for the store itself (sweeps, tokens by hash, migrations, tenants) and the event log's shared helpers (the parts that are not one tenant's)", () => {
    expect(EXEMPTIONS.filter((e) => !["SqliteStore", "PostgresStore", "SqliteConnection", "PgEventLog"].includes(e.at.split(".")[0]!))).toEqual([]);
  });
});

describe("the audit catches", () => {
  const gapsIn = (srcs: Record<Backend, string>) => audit(srcs).gaps.map((g) => `${g.backend} ${g.id}: ${g.note}`);

  it.each([
    ["postgres", "getJob", "`SELECT * FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId]", "`SELECT * FROM ${this.t.jobs} WHERE id = $1 AND $2::text IS NOT NULL`, [id, this.tenantId]", "PostgresTenantStore.jobRow#1", "no tenant_id in the statement"],
    ["postgres", "the claim query", "WHERE c.tenant_id = $6 AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2", "WHERE $6::text IS NOT NULL AND queue = ANY($1::text[]) AND state = 'waiting' AND run_at <= $2", "PostgresTenantStore.claimNext#5", "not constrained to the tenant: jobs c"], // the pick; the UPDATE still has its own
    ["postgres", "the dependency parent lookup", "SELECT id, state FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND tenant_id = $2 ORDER BY id FOR SHARE", "SELECT id, state FROM ${this.t.jobs} WHERE id = ANY($1::text[]) AND $2::text IS NOT NULL ORDER BY id FOR SHARE", "PostgresTenantStore.insertBatch#1", "no tenant_id in the statement"],
    ["sqlite", "getJob", 'this.get("SELECT * FROM jobs WHERE id = ? AND tenant_id = ?", id, this.tenantId)', 'this.get("SELECT * FROM jobs WHERE id = ? AND ? IS NOT NULL", id, this.tenantId)', "SqliteTenantStore.jobRow#1", "no tenant_id in the statement"],
    ["sqlite", "the claim query", "WHERE tenant_id = ? AND queue IN (${placeholders}) AND state = 'waiting' AND run_at <= ?", "WHERE ? IS NOT NULL AND queue IN (${placeholders}) AND state = 'waiting' AND run_at <= ?", "SqliteTenantStore.pickClaimable#1", "not constrained to the tenant: jobs"],
    ["sqlite", "the dependency parent lookup", 'this.get("SELECT state FROM jobs WHERE id = ? AND tenant_id = ?", d.parentId, this.tenantId)', 'this.get("SELECT state FROM jobs WHERE id = ? AND ? IS NOT NULL", d.parentId, this.tenantId)', "SqliteTenantStore.insertBatch#1", "no tenant_id in the statement"],
    ["postgres", "the batch counts' update (in the event log's helper)", "WHERE tenant_id = $10 AND id = $11 RETURNING *", "WHERE $10::text IS NOT NULL AND id = $11 RETURNING *", "PgEventLog.moveBatch#1", "no tenant_id in the statement"],
    ["sqlite", "getBatch", 'this.get("SELECT * FROM batches WHERE id = ? AND tenant_id = ?", batchId, this.tenantId)', 'this.get("SELECT * FROM batches WHERE id = ? AND ? IS NOT NULL", batchId, this.tenantId)', "SqliteTenantStore.batchRow#1", "no tenant_id in the statement"],
  ] as const)("%s: the tenant condition removed from %s", (backend, _what, from, to, at, why) => {
    expect(gapsIn(altered(backend, from, to))).toEqual([`${backend} ${at}: ${why}`]);
  });

  it("a tenant_id placeholder bound to something other than this.tenantId", () => {
    const srcs = altered("postgres", "`SELECT * FROM ${this.t.jobs} WHERE id = $1 AND tenant_id = $2`, [id, this.tenantId]", "`SELECT * FROM ${this.t.jobs} WHERE tenant_id = $1 AND id = $2`, [id, this.tenantId]");
    expect(gapsIn(srcs)).toEqual(["postgres PostgresTenantStore.jobRow#1: tenant_id placeholder bound to id, not this.tenantId"]);
    const swapped = altered("sqlite", '"SELECT * FROM webhooks WHERE id = ? AND tenant_id = ?", id, this.tenantId', '"SELECT * FROM webhooks WHERE id = ? AND tenant_id = ?", this.tenantId, id');
    expect(gapsIn(swapped)).toEqual(["sqlite SqliteTenantStore.getWebhook#1: tenant_id placeholder bound to id, not this.tenantId"]);
  });

  it("one branch of a UNION left unconstrained, even when another branch uses the same alias", () => {
    const srcs = altered("sqlite", "WHERE j.tenant_id = ? AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.tenant_id = j.tenant_id", "WHERE ? IS NOT NULL AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.tenant_id = j.tenant_id");
    expect(gapsIn(srcs)).toEqual(["sqlite SqliteTenantStore.listQueues#1: not constrained to the tenant: jobs j, queues q"]);
  });

  it("a joined tenant table not tied to the tenant", () => {
    const srcs = altered("postgres", "JOIN ${this.t.jobs} j ON j.id = e.job_id WHERE e.job_id = $1 AND j.tenant_id = $2", "JOIN ${this.t.jobs} j ON j.id = e.job_id JOIN ${this.t.webhooks} w ON w.id = e.type WHERE e.job_id = $1 AND j.tenant_id = $2");
    expect(gapsIn(srcs)).toEqual(["postgres PostgresTenantStore.listJobEvents#1: not constrained to the tenant: webhooks w"]);
  });

  it("job_events or webhook_deliveries read without their parent", () => {
    const srcs = altered("postgres", "`SELECT e.* FROM ${this.t.events} e JOIN ${this.t.jobs} j ON j.id = e.job_id WHERE e.job_id = $1 AND j.tenant_id = $2 ORDER BY e.id`", "`SELECT e.* FROM ${this.t.events} e WHERE e.job_id = $1 AND $2::text IS NOT NULL ORDER BY e.id`");
    expect(gapsIn(srcs)).toEqual(["postgres PostgresTenantStore.listJobEvents#1: job_events without its parent (jobs)"]);
  });

  it("a lock key without the tenant", () => {
    const srcs = altered("postgres", "[this.schema, this.tenantId, queue]", '[this.schema, "", queue]');
    expect(gapsIn(srcs)).toEqual(["postgres PostgresTenantStore.lockQueue#1: no table, and this.tenantId not among the parameters"]);
  });

  it("the tenant only in a conditional part of a built statement", () => {
    const srcs = altered("postgres", 'const where: string[] = ["tenant_id = $1"];', 'const where: string[] = [];\n    if (filter.queue) where.push("tenant_id = $1");');
    // (The listing's statement is in matching(), which listJobs, previews and bulk actions share.)
    expect(gapsIn(srcs)).toEqual(["postgres PostgresTenantStore.matching#1: tenant_id only in a conditional part"]);
  });

  it("an exemption no statement needs (stale), and a statement whose exemption is gone (a gap)", () => {
    const extra = { backend: "sqlite" as const, at: "SqliteTenantStore.getJob", reason: "no reason" };
    expect(audit(sources, [...EXEMPTIONS, extra]).stale).toEqual([extra]);
    const without = audit(
      sources,
      EXEMPTIONS.filter((e) => !(e.backend === "postgres" && e.at === "PostgresStore.findTokenByHash")),
    );
    expect(without.gaps.map((g) => `${g.backend} ${g.id}: ${g.note}`)).toEqual(["postgres PostgresStore.findTokenByHash#1: no tenant_id in the statement"]);
  });

  it("SQL run in a way the audit doesn't know", () => {
    const srcs = altered("sqlite", "  async getQueue(name: string)", '  private sneaky = "SELECT * FROM jobs";\n  async getQueue(name: string)');
    expect(audit(srcs).stray.map((s) => `${s.backend} ${s.at}: ${s.text}`)).toEqual(['sqlite SqliteTenantStore.(module): "SELECT * FROM jobs"']);
  });
});
