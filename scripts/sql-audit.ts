// SQL audit: every SQL statement in both stores, the tables it touches, and how it is kept to one
// tenant, or the explicit reason it isn't. Reads the sources with the TypeScript compiler API, so
// it sees the statements as written, not as a test happens to run them.
//
//   npx tsx scripts/sql-audit.ts           write docs/sql-audit.md
//   npx tsx scripts/sql-audit.ts --check   fail if there is a gap, a stale exemption, a SQL
//                                          literal the audit can't place, or the report is outdated
//
// test/unit/sql-audit.test.ts runs the same checks with the test suite.
//
// A statement is a call that runs SQL: `x.query(sql, params)` / `x.exec(sql)` in the PostgreSQL
// store, `this.get|all|run|changed(sql, ...params)` / `db.exec(sql)` / `db.prepare(sql)` in the
// SQLite store. Its text is rebuilt from the source: string and template literals, the local and
// module constants they use (`where`, `sameLease`, `slot`, `JOB_COLUMNS`, ...), arrays joined with
// `.join(sep)` (elements, plus `push`es: conditional ones are shown as `{? ... }` and don't count
// towards the tenant condition), and `${this.t.x}` as the table it names. What can't be rebuilt is
// shown as `‹expression›`.
//
// How a statement passes:
//   tenant    touches a tenant table (TENANT_TABLES), its text has tenant_id (outside any
//             conditional part), and its parameters bind this.tenantId (outside any conditional
//             push). In the helpers the event log's tenant views share (SqliteConnection,
//             PgEventLog), whose methods take the tenant as a parameter named `tenant`, that
//             parameter stands for this.tenantId: the views pass their own. Where the placeholder can be matched to its parameter (`tenant_id = $n` or
//             `tenant_id = ?` against a literal argument list, or the tenant_id column of an
//             INSERT), it must be this.tenantId: "checked"; otherwise "bound".
//   parent    touches job_events or webhook_deliveries, which have no tenant column: it must
//             also touch the parent (jobs, webhooks) and pass as `tenant` through it.
//   lock-key  touches no table (an advisory lock, a notification) and binds this.tenantId.
//   control   transaction control or a connection setting (BEGIN, COMMIT, PRAGMA, SET LOCAL).
//   exempt    none of the above, with an explicit reason in EXEMPTIONS (the sweeps across
//             tenants, the token lookup by hash, migrations, the tenants registry).
// Anything else is a gap. An exemption that no statement needs is stale. A SQL-looking literal
// that isn't part of any statement is stray (SQL run some way the audit doesn't know).
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import ts from "typescript";

export type Backend = "sqlite" | "postgres";
export type Verdict = "tenant" | "parent" | "lock-key" | "control" | "exempt" | "gap";

/** Tables with a tenant_id column. */
export const TENANT_TABLES = ["jobs", "job_dependencies", "queues", "schedules", "webhooks", "flow_events", "api_tokens", "audit_log", "events", "event_consumers", "metric_samples", "rate_limit_buckets", "job_groups", "job_archive", "batches", "workers", "queue_breakers"];
/** Tables without one, and the parent through which a statement must reach the tenant. */
export const CHILD_TABLES: Record<string, string> = { job_events: "jobs", webhook_deliveries: "webhooks" };
const ALL_TABLES = [...TENANT_TABLES, ...Object.keys(CHILD_TABLES), "event_sequence", "tenants", "system_tokens", "audit_retention", "schema_migrations", "sqlite_master", "pg_namespace"];

export interface Exemption {
  backend: Backend;
  /** Class.method */
  at: string;
  reason: string;
}

/** Statements that are allowed to run without a tenant condition, and why. */
export const EXEMPTIONS: Exemption[] = [
  ...(["sqlite", "postgres"] as const).flatMap((backend): Exemption[] => {
    const store = backend === "sqlite" ? "SqliteStore" : "PostgresStore";
    return [
      { backend, at: `${store}.migrate`, reason: "migrations: schema changes, before any tenant exists" },
      { backend, at: `${store}.migrationState`, reason: "migrations: reads the migration history" },
      { backend, at: `${store}.recordMigration`, reason: "migrations: records an applied migration" },
      { backend, at: `${store}.tenantStatus`, reason: "tenants registry: the gate's lookup of a tenant by id" },
      { backend, at: `${store}.insertTenant`, reason: "tenants registry" },
      { backend, at: `${store}.getTenant`, reason: "tenants registry" },
      { backend, at: `${store}.listTenants`, reason: "tenants registry" },
      { backend, at: `${store}.updateTenant`, reason: "tenants registry: status and quotas, changed by system tokens and the CLI only" },
      { backend, at: `${store}.listAudit`, reason: "audit log across tenants, for system tokens (optionally one tenant's)" },
      { backend, at: `${store}.deleteAuditBefore`, reason: "retention sweep of the audit log, across tenants, in small batches" },
      { backend, at: `${store}.findExpiredLeases`, reason: "sweep across active tenants: returns rows with their tenant; the reaper acts through each row's tenant view" },
      { backend, at: `${store}.promoteDelayed`, reason: "sweep across active tenants, a fair share each; promotion changes no tenant_id" },
      { backend, at: `${store}.deleteFinishedBefore`, reason: "sweep across active tenants (retention), a fair share each; dependents matched within the row's tenant" },
      {
        backend,
        at: `${store}.expireJobs`,
        reason: "sweep across active tenants (per-queue retention): groups by (tenant, queue, state), each group's limits from its own tenant's queue, a fair share per tenant; dependents matched within the row's tenant",
      },
      { backend, at: `${store}.reconcileBlocked`, reason: "sweep across active tenants: finds blocked jobs (dependencies matched within the row's tenant), settled through each tenant's view" },
      { backend, at: `${store}.findDueSchedules`, reason: "sweep across active tenants: returns schedules with their tenant; the scheduler fires each through its tenant's view" },
      { backend, at: `${store}.deleteConsumer`, reason: "system consumers (tenant_id ''): the metrics folder's; a tenant's consumers are removed through its own view" },
      { backend, at: `${store}.eventLogStats`, reason: "the event log as a whole: rows, positions and every consumer's backlog, for the log-wide gauges and the operator" },
      { backend, at: `${store}.pruneEvents`, reason: "retention of the event log across tenants: by age and row cap, below every consumer's cursor (any tenant's)" },
      { backend, at: `${store}.listAllWebhooks`, reason: "sweep across active tenants: returns webhooks with their tenant; the dispatcher fans out through each tenant's view" },
      { backend, at: `${store}.claimDeliveries`, reason: "sweep across active tenants: leases due deliveries and returns them with their webhook's tenant; they are sent and recorded through each tenant's view" },
      { backend, at: `${store}.countDeliveries`, reason: "deliveries by status across tenants, for the operator; a tenant's view counts its own" },
      { backend, at: `${store}.findPendingDeliveries`, reason: "sweep across active tenants: returns deliveries with their webhook's tenant; sent through each tenant's view" },
      { backend, at: `${store}.findTokenByHash`, reason: "token lookup by hash: authentication, before the tenant is known; the token row names its tenant" },
      { backend, at: `${store}.findCredential`, reason: "credential lookup by hash: authentication, before the tenant is known; returns the token's tenant and its status, or a system token" },
      { backend, at: `${store}.insertSystemToken`, reason: "system-token registry: system tokens belong to no tenant" },
      { backend, at: `${store}.listSystemTokens`, reason: "system-token registry" },
      { backend, at: `${store}.revokeSystemToken`, reason: "system-token registry" },
      { backend, at: `${store}.touchSystemToken`, reason: "system-token registry" },
    ];
  }),
  { backend: "postgres", at: "PostgresStore.schemaExists", reason: "migrations: whether the schema exists" },
  { backend: "postgres", at: "PostgresStore.deleteVerdicts", reason: "part of the retention sweeps across active tenants: flow verdicts whose flow has no jobs left in its own tenant" },
  { backend: "postgres", at: "PostgresStore.sequenceEvents", reason: "gives committed events their positions, every tenant's, in commit order: one global order" },
  // The event log's helpers, shared by the store and every tenant view. Their methods take the
  // tenant as a parameter (see the header); what is exempt is only the part that is not one tenant's.
  ...(["SqliteConnection", "PgEventLog"] as const).flatMap((cls): Exemption[] => {
    const backend = cls === "SqliteConnection" ? ("sqlite" as const) : ("postgres" as const);
    return [
      { backend, at: `${cls}.lastPosition`, reason: "the log's position counter: one global order for every tenant" },
      { backend, at: `${cls}.listEvents`, reason: "no tenant given: every tenant's events, for the system consumers (the metrics folder), the sequencer's readers and the event stream's tail, which filter by tenant themselves" },
      { backend, at: `${cls}.listConsumers`, reason: "no tenant given: every tenant's consumers, for the dispatcher's sweep and the log's statistics" },
      { backend, at: `${cls}.listMetricSamples`, reason: "no tenant given: every tenant's folded samples (each carries its tenant)" },
    ];
  }),
  { backend: "sqlite", at: "SqliteConnection.registerConsumer", reason: "the oldest event in the log: where a new consumer of any tenant starts (a position, not a row)" },
  { backend: "postgres", at: "PgEventLog.consumeEvents", reason: "a system consumer (tenant '') reads every tenant's events; and the log's last position, which is one global counter" },
  { backend: "postgres", at: "PgEventLog.addMetricSamples", reason: "one statement for the samples of every tenant of a batch (a system consumer folds them): each sample is written with its own tenant" },
  { backend: "sqlite", at: "SqliteConnection.writeEvents", reason: "writes each event with the tenant it is about (domainEventTenant), in the change's transaction" },
  { backend: "postgres", at: "PgEventLog.recordEvents", reason: "writes each event with the tenant it is about (domainEventTenant), in the change's transaction; the history rows it carries are checked against the caller's tenant (checkTenant)" },
];

export interface Statement {
  backend: Backend;
  file: string;
  /** Class.method#n, n counting the statements in the method from 1. */
  id: string;
  cls: string;
  method: string;
  line: number;
  sql: string;
  tables: string[];
  verdict: Verdict;
  /** How it passes (or why it doesn't). */
  note: string;
}

/**
 * Methods that assemble SQL from fragments at run time (a statement built by pushing pieces onto
 * arrays, or by a helper returning text): the audit can't rebuild the statement, so its literals
 * are accepted as fragments, and the statement itself must be exempt or delegated (see below).
 */
export const ASSEMBLED: Exemption[] = [
  { backend: "postgres", at: "PgEventLog.recordEvents", reason: "the statement that records a change's events (and its history rows) is assembled from CTEs; every event is written with the tenant it is about" },
  { backend: "postgres", at: "PgEventLog.historySql", reason: "builds the INSERT of history rows; with a tenant, rows are written only for that tenant's jobs (joined on tenant_id)" },
];

/** A tenant view's call whose SQL comes from this helper passes if it hands the helper this.tenantId. */
const HISTORY_SQL = "this.log.historySql";

export interface Forwarder {
  backend: Backend;
  at: string;
  /** The call that passes its caller's SQL on. */
  call: string;
}

export interface Stray {
  backend: Backend;
  at: string;
  line: number;
  text: string;
}

export interface AuditResult {
  statements: Statement[];
  gaps: Statement[];
  stale: Exemption[];
  stray: Stray[];
  forwarders: Forwarder[];
}

export const STORE_FILES: Record<Backend, string> = {
  sqlite: "src/storage/sqlite-store.ts",
  postgres: "src/storage/postgres/postgres-store.ts",
};

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..");
export const REPORT_PATH = join(ROOT, "docs/sql-audit.md");

export function readSources(): Record<Backend, string> {
  return { sqlite: readFileSync(join(ROOT, STORE_FILES.sqlite), "utf8"), postgres: readFileSync(join(ROOT, STORE_FILES.postgres), "utf8") };
}

// ---------------------------------------------------------------------------------------------
// Rebuilding a statement's text

/** Text, and the part of it that is there whatever the run (without conditional pushes). */
interface Piece {
  text: string;
  sure: string;
}
const piece = (text: string, sure = text): Piece => ({ text, sure });
const marker = (node: ts.Node): Piece => piece(`‹${node.getText().replace(/\s+/g, " ")}›`);

class Resolver {
  /** Literals that ended up in some statement. */
  readonly consumed = new Set<ts.Node>();

  constructor(
    private readonly sf: ts.SourceFile,
    /** `this.t.<key>` → table name. */
    private readonly tables: Record<string, string>,
  ) {}

  resolve(node: ts.Expression): Piece {
    if (ts.isParenthesizedExpression(node) || ts.isAsExpression(node) || ts.isNonNullExpression(node) || ts.isSatisfiesExpression(node)) {
      return this.resolve(node.expression);
    }
    if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) {
      this.consumed.add(node);
      return piece(node.text);
    }
    if (ts.isTemplateExpression(node)) {
      this.consumed.add(node);
      let text = node.head.text;
      let sure = node.head.text;
      for (const span of node.templateSpans) {
        const p = this.resolve(span.expression);
        text += p.text + span.literal.text;
        sure += p.sure + span.literal.text;
      }
      return piece(text, sure);
    }
    if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.PlusToken) {
      const [a, b] = [this.resolve(node.left), this.resolve(node.right)];
      return piece(a.text + b.text, a.sure + b.sure);
    }
    if (ts.isIdentifier(node)) {
      const decl = this.declaration(node);
      if (decl?.initializer && !ts.isArrayLiteralExpression(unwrap(decl.initializer))) return this.resolve(decl.initializer);
      return marker(node);
    }
    if (ts.isPropertyAccessExpression(node)) {
      // this.t.jobs
      if (ts.isPropertyAccessExpression(node.expression) && node.expression.expression.kind === ts.SyntaxKind.ThisKeyword && node.expression.name.text === "t") {
        const table = this.tables[node.name.text];
        if (table) return piece(table);
      }
      return marker(node);
    }
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression) && node.expression.name.text === "join") {
      const sepArg = node.arguments[0];
      const sep = sepArg && (ts.isStringLiteral(sepArg) || ts.isNoSubstitutionTemplateLiteral(sepArg)) ? sepArg.text : ",";
      const items = this.arrayItems(node.expression.expression, (e) => this.resolve(e));
      if (items) {
        const text = [...items.sure.map((p) => p.text), ...items.maybe.map((p) => `{? ${p.text} }`)].join(sep);
        return piece(text, items.sure.map((p) => p.sure).join(sep));
      }
    }
    return marker(node);
  }

  /**
   * The elements of an array (a literal, or a local/module const initialised with one), and what
   * is pushed onto it: a push in the block that declares it is sure, any other may not happen.
   */
  arrayItems<T>(node: ts.Expression, each: (e: ts.Expression) => T): { sure: T[]; maybe: T[]; spread: boolean } | undefined {
    const fromLiteral = (lit: ts.ArrayLiteralExpression) => {
      let spread = false;
      const sure: T[] = [];
      for (const el of lit.elements) {
        if (ts.isSpreadElement(el)) {
          spread = true;
          const inner = this.arrayItems(el.expression, each);
          if (inner) sure.push(...inner.sure);
        } else sure.push(each(el));
      }
      return { sure, maybe: [] as T[], spread };
    };
    if (ts.isArrayLiteralExpression(node)) return fromLiteral(node);
    if (!ts.isIdentifier(node)) return undefined;
    const decl = this.declaration(node);
    const init = decl?.initializer && unwrap(decl.initializer);
    if (!decl || !init || !ts.isArrayLiteralExpression(init)) return undefined;
    const out = fromLiteral(init);
    const declBlock = decl.parent.parent.parent; // VariableDeclaration → List → Statement → Block
    const scope = enclosingFunction(decl) ?? this.sf;
    const name = node.text;
    const visit = (n: ts.Node) => {
      if (ts.isCallExpression(n) && ts.isPropertyAccessExpression(n.expression) && n.expression.name.text === "push" && ts.isIdentifier(n.expression.expression) && n.expression.expression.text === name) {
        const stmt = n.parent;
        const sure = ts.isExpressionStatement(stmt) && stmt.parent === declBlock;
        for (const a of n.arguments) {
          if (ts.isSpreadElement(a)) out.spread = true;
          else (sure ? out.sure : out.maybe).push(each(a));
        }
      }
      ts.forEachChild(n, visit);
    };
    visit(scope);
    return out;
  }

  /** The const/let a name refers to: in the enclosing functions, innermost first, then the module. */
  declaration(id: ts.Identifier): ts.VariableDeclaration | undefined {
    const name = id.text;
    for (let scope: ts.Node | undefined = enclosingFunction(id); scope; scope = enclosingFunction(scope)) {
      if (isParameterOf(scope, name)) return undefined;
      const found = findVariable(scope, name, scope);
      if (found) return found;
    }
    return findVariable(this.sf, name, this.sf);
  }
}

/** Without `as const`, `satisfies`, parentheses. */
function unwrap(e: ts.Expression): ts.Expression {
  while (ts.isAsExpression(e) || ts.isSatisfiesExpression(e) || ts.isParenthesizedExpression(e)) e = e.expression;
  return e;
}

function enclosingFunction(node: ts.Node): ts.SignatureDeclaration | undefined {
  for (let p = node.parent; p; p = p.parent) if (ts.isFunctionLike(p)) return p;
  return undefined;
}

function isParameterOf(fn: ts.Node, name: string): boolean {
  return ts.isFunctionLike(fn) && fn.parameters.some((p) => ts.isIdentifier(p.name) && p.name.text === name);
}

/** A variable declared in `scope` itself (not in a nested function). */
function findVariable(scope: ts.Node, name: string, root: ts.Node): ts.VariableDeclaration | undefined {
  let found: ts.VariableDeclaration | undefined;
  const visit = (n: ts.Node) => {
    if (found) return;
    if (n !== root && ts.isFunctionLike(n)) return;
    if (ts.isVariableDeclaration(n) && ts.isIdentifier(n.name) && n.name.text === name) {
      found = n;
      return;
    }
    ts.forEachChild(n, visit);
  };
  visit(scope);
  return found;
}

// ---------------------------------------------------------------------------------------------
// Finding the statements

interface Call {
  node: ts.CallExpression;
  sqlArg: ts.Expression;
  /** The parameters' expressions (for prepare: those of the chained get/all/run). */
  params: readonly ts.Expression[] | undefined;
  /** PostgreSQL: one array argument. SQLite: the arguments after the SQL. */
  style: "array" | "rest";
}

function receiverText(e: ts.Expression): string {
  return e.getText().replace(/\s+/g, "");
}

function findCalls(sf: ts.SourceFile, backend: Backend): Call[] {
  const calls: Call[] = [];
  const visit = (n: ts.Node) => {
    if (ts.isCallExpression(n) && ts.isPropertyAccessExpression(n.expression) && n.arguments.length > 0) {
      const name = n.expression.name.text;
      const recv = receiverText(n.expression.expression);
      if (backend === "postgres" && (name === "query" || name === "exec") && recv !== "this.db.listen") {
        calls.push({ node: n, sqlArg: n.arguments[0]!, params: n.arguments[1] ? [n.arguments[1]] : [], style: "array" });
      }
      if (backend === "sqlite") {
        const viaStore = ["this", "this.c"].includes(recv) && ["get", "all", "run", "changed"].includes(name);
        const viaDb = ["this.db", "this.c.db"].includes(recv) && ["exec", "prepare"].includes(name);
        if (viaStore) calls.push({ node: n, sqlArg: n.arguments[0]!, params: n.arguments.slice(1), style: "rest" });
        if (viaDb) {
          // db.prepare(sql).all(...params): the parameters are the chained call's.
          const chained = ts.isPropertyAccessExpression(n.parent) && ts.isCallExpression(n.parent.parent) ? n.parent.parent : undefined;
          calls.push({ node: n, sqlArg: n.arguments[0]!, params: chained ? chained.arguments : [], style: "rest" });
        }
      }
    }
    ts.forEachChild(n, visit);
  };
  visit(sf);
  return calls;
}

function owner(node: ts.Node): { cls: string; method: string } {
  let method = "(module)";
  let cls = "(module)";
  for (let p: ts.Node | undefined = node.parent; p; p = p.parent) {
    if (method === "(module)") {
      if ((ts.isMethodDeclaration(p) || ts.isGetAccessor(p) || ts.isFunctionDeclaration(p)) && p.name) method = p.name.getText();
      else if (ts.isConstructorDeclaration(p)) method = "constructor";
    }
    if (ts.isClassDeclaration(p) && p.name) {
      cls = p.name.text;
      break;
    }
  }
  return { cls, method };
}

/** `this.t = { jobs: `${q}.jobs`, ... }` in the PostgreSQL store: key → table. */
function pgTables(sf: ts.SourceFile): Record<string, string> {
  const out: Record<string, string> = {};
  const visit = (n: ts.Node) => {
    if (ts.isBinaryExpression(n) && n.left.getText() === "this.t" && ts.isObjectLiteralExpression(n.right)) {
      for (const p of n.right.properties) {
        if (ts.isPropertyAssignment(p) && ts.isTemplateExpression(p.initializer)) out[p.name.getText()] = p.initializer.templateSpans.at(-1)!.literal.text.replace(/^\./, "");
      }
    }
    ts.forEachChild(n, visit);
  };
  visit(sf);
  return out;
}

// ---------------------------------------------------------------------------------------------
// Judging them

const CONTROL = /^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|PRAGMA|SET\s+LOCAL)\b/i;
const SQL_START = /^\s*(SELECT|INSERT|UPDATE|DELETE|WITH|CREATE|DROP|ALTER)\s/i;

function tablesOf(sql: string): string[] {
  const found = new Set<string>();
  const re = /\b(?:FROM|JOIN|INTO|UPDATE|TABLE)\s+(?:"?\w+"?\.)?(\w+)/gi;
  for (const m of sql.matchAll(re)) if (ALL_TABLES.includes(m[1]!)) found.add(m[1]!);
  return ALL_TABLES.filter((t) => found.has(t));
}

/**
 * Whether the statement binds this.tenantId to its tenant_id: "checked" where the placeholder
 * could be matched to its parameter, "bound" where it only could be seen that both are there, or
 * a reason it doesn't.
 */
function tenantBinding(sql: Piece, params: { sure: string[]; maybe: string[]; spread: boolean } | undefined, call: Call): { ok: boolean; how: string; source?: string } {
  if (!/\btenant_id\b/.test(sql.sure)) return { ok: false, how: /\btenant_id\b/.test(sql.text) ? "tenant_id only in a conditional part" : "no tenant_id in the statement" };
  const bindsTenant = (p: string) => /\bthis\.tenantId\b/.test(p) || p === "tenant";
  if (!params || !params.sure.some(bindsTenant)) return { ok: false, how: params?.maybe.some(bindsTenant) ? "this.tenantId only in a conditional push" : "this.tenantId not among the parameters" };
  // Match placeholders to parameters where the parameter list is literal and complete (and, for
  // `?`, nothing the audit couldn't rebuild comes before the placeholder in the text).
  const paramsExact = !params.spread && params.maybe.length === 0;
  const countable = (before: string) => paramsExact && !before.includes("‹");
  const positions: number[] = [];
  if (paramsExact) for (const m of sql.sure.matchAll(/\btenant_id\s*=\s*\$(\d+)\b/g)) positions.push(Number(m[1]) - 1);
  for (const m of sql.sure.matchAll(/\btenant_id\s*=\s*\?/g)) {
    const before = sql.sure.slice(0, m.index! + m[0].length);
    if (countable(before)) positions.push((before.match(/\?/g) ?? []).length - 1);
  }
  const insert = /INSERT\s+INTO\s+\S+\s*\(([^)]*)\)\s*VALUES\s*\(([^)]*)\)/i.exec(sql.sure);
  if (insert && !insert[1]!.includes("‹") && !insert[2]!.includes("‹")) {
    const cols = insert[1]!.split(",").map((c) => c.trim());
    const vals = insert[2]!.split(",").map((v) => v.trim());
    const at = cols.indexOf("tenant_id");
    const v = vals[at];
    if (at >= 0 && v !== undefined) {
      if (/^\$\d+$/.test(v) && paramsExact) positions.push(Number(v.slice(1)) - 1);
      else if (v === "?" && countable(sql.sure.slice(0, insert.index))) positions.push(vals.slice(0, at + 1).filter((x) => x === "?").length - 1);
    }
  }
  if (positions.length > 0) {
    const bound = positions.filter((i) => params.sure[i] !== undefined && bindsTenant(params.sure[i]!));
    if (bound.length === 0) return { ok: false, how: `tenant_id placeholder bound to ${positions.map((i) => params.sure[i] ?? "nothing").join(", ")}, not this.tenantId` };
    return { ok: true, how: "checked", source: sourceOf(bound.map((i) => params.sure[i]!)) };
  }
  return { ok: true, how: "bound", source: sourceOf(params.sure.filter(bindsTenant)) };
}

/** What the tenant is, where a statement binds it: the store's own, or a helper's `tenant` parameter. */
const sourceOf = (bound: string[]) => (bound.some((p) => /\bthis\.tenantId\b/.test(p)) ? "this.tenantId" : "the tenant parameter");

const NOT_ALIAS = new Set(["where", "on", "join", "left", "right", "inner", "outer", "cross", "order", "group", "set", "using", "limit", "union", "returning", "for", "and", "or", "as", "select", "values", "natural", "full", "lateral", "having", "window", "except", "intersect", "indexed", "not"]);

/**
 * Every reference to a tenant table (FROM, JOIN, UPDATE, DELETE FROM) must be constrained: its
 * tenant_id compared with a placeholder, or equal to the tenant_id of a reference that is. Names
 * resolve the way SQL scopes them: each parenthesised subquery, and each branch of a UNION,
 * EXCEPT or INTERSECT, is a scope; `x.tenant_id` means the nearest enclosing reference aliased x,
 * and an unqualified tenant_id the one unaliased reference of its own scope. Returns the
 * references that aren't constrained. (INSERT targets are checked through their column.)
 */
function unconstrainedRefs(sql: string): string[] {
  // The chain of scopes around each position, innermost last.
  const setOps = new Set([...sql.matchAll(/\b(?:UNION|EXCEPT|INTERSECT)\b/gi)].map((m) => m.index!));
  const frames: { start: number; branch: number }[] = [{ start: -1, branch: 0 }];
  const chain: string[][] = [];
  for (let i = 0; i < sql.length; i++) {
    if (sql[i] === "(") frames.push({ start: i, branch: 0 });
    if (setOps.has(i)) frames.at(-1)!.branch++;
    chain.push(frames.map((f) => `${f.start}:${f.branch}`));
    if (sql[i] === ")" && frames.length > 1) frames.pop();
  }
  const refs: { table: string; alias: string; aliased: boolean; scope: string }[] = [];
  for (const m of sql.matchAll(/\b(?:FROM|JOIN|UPDATE)\s+(\w+)(?:\s+(?:AS\s+)?(\w+))?/gi)) {
    const table = m[1]!;
    if (!TENANT_TABLES.includes(table)) continue;
    const alias = m[2] && !NOT_ALIAS.has(m[2].toLowerCase()) ? m[2] : undefined;
    refs.push({ table, alias: alias ?? table, aliased: alias !== undefined, scope: chain[m.index!]!.at(-1)! });
  }
  /** The reference `name.tenant_id` at `at` means (nearest enclosing scope first). */
  const lookup = (name: string, at: number) => {
    for (const scope of [...chain[at]!].reverse()) {
      const r = refs.find((x) => x.alias === name && x.scope === scope);
      if (r) return r;
    }
    return undefined;
  };
  const placeholder = String.raw`(?:\$\d+|\?|\$‹[^›]*›)`;
  const constrained = new Set<(typeof refs)[number]>();
  for (const m of sql.matchAll(new RegExp(String.raw`\b(\w+)\.tenant_id\s*=\s*${placeholder}|${placeholder}\s*=\s*(\w+)\.tenant_id\b`, "g"))) {
    const r = lookup((m[1] ?? m[2])!, m.index!);
    if (r) constrained.add(r);
  }
  for (const m of sql.matchAll(new RegExp(String.raw`(?<![\w.])tenant_id\s*=\s*${placeholder}`, "g"))) {
    const here = refs.filter((r) => !r.aliased && r.scope === chain[m.index!]!.at(-1));
    if (here.length === 1) constrained.add(here[0]!);
  }
  // x.tenant_id = y.tenant_id: constrained together.
  const pairs = [...sql.matchAll(/\b(\w+)\.tenant_id\s*=\s*(\w+)\.tenant_id\b/g)].map((m) => [lookup(m[1]!, m.index!), lookup(m[2]!, m.index!)] as const);
  for (let changed = true; changed; ) {
    changed = false;
    for (const [a, b] of pairs) {
      if (a && b && constrained.has(a) !== constrained.has(b)) {
        constrained.add(a);
        constrained.add(b);
        changed = true;
      }
    }
  }
  return refs.filter((r) => !constrained.has(r)).map((r) => (r.aliased ? `${r.table} ${r.alias}` : r.table));
}

function judge(sql: Piece, tables: string[], params: ReturnType<typeof paramTexts>, call: Call): { verdict: Verdict; note: string } {
  if (CONTROL.test(sql.text)) return { verdict: "control", note: "transaction control / connection setting" };
  const binding = tenantBinding(sql, params, call);
  const children = tables.filter((t) => CHILD_TABLES[t]);
  if (children.length > 0) {
    const missing = children.filter((c) => !tables.includes(CHILD_TABLES[c]!));
    if (missing.length > 0) return { verdict: "gap", note: `${missing.join(", ")} without its parent (${missing.map((c) => CHILD_TABLES[c]).join(", ")})` };
    if (!binding.ok) return { verdict: "gap", note: binding.how };
    const loose = unconstrainedRefs(sql.sure);
    if (loose.length > 0) return { verdict: "gap", note: `not constrained to the tenant: ${loose.join(", ")}` };
    return { verdict: "parent", note: `via ${children.map((c) => CHILD_TABLES[c]).join(", ")}: tenant_id ← ${binding.source} (${binding.how})` };
  }
  if (tables.some((t) => TENANT_TABLES.includes(t))) {
    if (!binding.ok) return { verdict: "gap", note: binding.how };
    const loose = unconstrainedRefs(sql.sure);
    if (loose.length > 0) return { verdict: "gap", note: `not constrained to the tenant: ${loose.join(", ")}` };
    return { verdict: "tenant", note: `tenant_id ← ${binding.source} (${binding.how})` };
  }
  if (tables.length === 0 && params?.sure.some((p) => /\bthis\.tenantId\b/.test(p))) return { verdict: "lock-key", note: "no table; binds this.tenantId" };
  // A tenant's own row in tenants (its quotas): id bound to this.tenantId.
  if (tables.length === 1 && tables[0] === "tenants") {
    const own = (t: string) => t.replace(/(?<![\w.])id\s*=/g, "tenant_id =");
    const row = tenantBinding(piece(own(sql.text), own(sql.sure)), params, call);
    if (row.ok) return { verdict: "tenant", note: `its own tenants row: id ← this.tenantId (${row.how})` };
  }
  return { verdict: "gap", note: tables.length === 0 ? "no table, and this.tenantId not among the parameters" : `only ${tables.join(", ")}` };
}

/** The text of the expression a local const was initialised with (an array built by a call), if `arg` is one. */
function localInitializer(r: Resolver, arg: ts.Expression): string | undefined {
  if (!ts.isIdentifier(arg)) return undefined;
  const init = r.declaration(arg)?.initializer;
  return init ? init.getText().replace(/\s+/g, " ") : undefined;
}

/** The parameters' source texts: for a literal array or a local array (with its pushes), each element. */
function paramTexts(r: Resolver, call: Call): { sure: string[]; maybe: string[]; spread: boolean } | undefined {
  const text = (e: ts.Expression) => e.getText().replace(/\s+/g, " ");
  if (!call.params) return undefined;
  if (call.style === "array") {
    const arg = call.params[0];
    if (!arg) return { sure: [], maybe: [], spread: false };
    return r.arrayItems(arg, text) ?? { sure: [localInitializer(r, arg) ?? text(arg)], maybe: [], spread: true };
  }
  const out = { sure: [] as string[], maybe: [] as string[], spread: false };
  for (const a of call.params) {
    if (ts.isSpreadElement(a)) {
      out.spread = true;
      const inner = r.arrayItems(a.expression, text);
      if (inner) {
        out.sure.push(...inner.sure);
        out.maybe.push(...inner.maybe);
      } else out.sure.push(text(a));
    } else out.sure.push(text(a));
  }
  return out;
}

// ---------------------------------------------------------------------------------------------

export function audit(sources: Record<Backend, string> = readSources(), exemptions: Exemption[] = EXEMPTIONS): AuditResult {
  const statements: Statement[] = [];
  const forwarders: Forwarder[] = [];
  const stray: Stray[] = [];
  const usedAssembled = new Set<string>();
  for (const backend of ["sqlite", "postgres"] as const) {
    const sf = ts.createSourceFile(STORE_FILES[backend], sources[backend], ts.ScriptTarget.ES2022, true);
    const r = new Resolver(sf, backend === "postgres" ? pgTables(sf) : {});
    const counts = new Map<string, number>();
    for (const call of findCalls(sf, backend)) {
      const { cls, method } = owner(call.node);
      const at = `${cls}.${method}`;
      // A helper passing its caller's SQL on: the caller's call is the statement.
      if (ts.isIdentifier(call.sqlArg) && r.declaration(call.sqlArg) === undefined && isParameterOf(enclosingFunction(call.node)!, call.sqlArg.text)) {
        forwarders.push({ backend, at, call: call.node.getText().replace(/\s+/g, " ") });
        continue;
      }
      // History rows through the shared builder: the tenant is its third argument.
      if (ts.isCallExpression(call.sqlArg) && call.sqlArg.expression.getText() === HISTORY_SQL) {
        const own = call.sqlArg.arguments[2]?.getText() === "this.tenantId";
        const n = (counts.get(at) ?? 0) + 1;
        counts.set(at, n);
        statements.push({
          backend,
          file: STORE_FILES[backend],
          id: `${at}#${n}`,
          cls,
          method,
          line: sf.getLineAndCharacterOfPosition(call.node.getStart()).line + 1,
          sql: `‹${call.sqlArg.getText().replace(/\s+/g, " ")}›`,
          tables: ["job_events", "jobs"],
          verdict: own ? "parent" : "gap",
          note: own ? "via jobs: history rows from PgEventLog.historySql, written only for jobs whose tenant_id = this.tenantId (the helper's tenant argument)" : "history rows written without the tenant argument",
        });
        continue;
      }
      const sql = r.resolve(call.sqlArg);
      const norm = (s: string) => s.replace(/\s+/g, " ").trim();
      const text = piece(norm(sql.text), norm(sql.sure));
      const params = paramTexts(r, call);
      const tables = tablesOf(text.text);
      const n = (counts.get(at) ?? 0) + 1;
      counts.set(at, n);
      let { verdict, note } = judge(text, tables, params, call);
      if (verdict === "gap") {
        const ex = exemptions.find((e) => e.backend === backend && e.at === at);
        if (ex) ({ verdict, note } = { verdict: "exempt", note: ex.reason });
      }
      statements.push({ backend, file: STORE_FILES[backend], id: `${at}#${n}`, cls, method, line: sf.getLineAndCharacterOfPosition(call.node.getStart()).line + 1, sql: text.text, tables, verdict, note });
    }
    const visit = (n: ts.Node) => {
      if ((ts.isStringLiteral(n) || ts.isNoSubstitutionTemplateLiteral(n) || ts.isTemplateExpression(n)) && !r.consumed.has(n)) {
        const head = ts.isTemplateExpression(n) ? n.head.text : n.text;
        if (SQL_START.test(head)) {
          const { cls, method } = owner(n);
          const assembled = ASSEMBLED.find((a) => a.backend === backend && a.at === `${cls}.${method}`);
          if (assembled) usedAssembled.add(`${backend}:${assembled.at}`);
          else stray.push({ backend, at: `${cls}.${method}`, line: sf.getLineAndCharacterOfPosition(n.getStart()).line + 1, text: n.getText().replace(/\s+/g, " ").slice(0, 120) });
        }
      }
      ts.forEachChild(n, visit);
    };
    visit(sf);
  }
  const used = new Set(statements.filter((s) => s.verdict === "exempt").map((s) => `${s.backend}:${s.cls}.${s.method}`));
  return {
    statements,
    gaps: statements.filter((s) => s.verdict === "gap"),
    stale: [...exemptions.filter((e) => !used.has(`${e.backend}:${e.at}`)), ...ASSEMBLED.filter((a) => !usedAssembled.has(`${a.backend}:${a.at}`))],
    stray,
    forwarders,
  };
}

// ---------------------------------------------------------------------------------------------
// The report

const VERDICTS: Verdict[] = ["tenant", "parent", "lock-key", "control", "exempt", "gap"];

export function renderReport(result: AuditResult): string {
  const cell = (s: string) => s.replace(/\|/g, "\\|");
  const out: string[] = [];
  out.push("# SQL audit: tenant conditions");
  out.push("");
  out.push("<!-- Generated by `npm run audit:sql` (scripts/sql-audit.ts). Do not edit: test/unit/sql-audit.test.ts fails when this is out of date. -->");
  out.push("");
  out.push("Every SQL statement in the two stores, the tables it touches, and how it is kept to one tenant, or the explicit reason it isn't.");
  out.push("The rules are in the header of `scripts/sql-audit.ts`. In short:");
  out.push("");
  out.push("- **tenant**: the statement's text has `tenant_id` and its parameters bind `this.tenantId`. *checked*: the placeholder was matched to its parameter; *bound*: both are there (the list is built at run time).");
  out.push("- **parent**: `job_events` / `webhook_deliveries` have no tenant column; the statement joins the parent (`jobs` / `webhooks`) and binds the tenant there.");
  out.push("- **lock-key**: no table (an advisory lock or a notification); the key or payload binds `this.tenantId`.");
  out.push("- **control**: transaction control or a connection setting.");
  out.push("- **exempt**: runs across tenants on purpose; the reason is given.");
  out.push("");
  out.push("In the SQL, `{? ... }` is a part added only sometimes (a conditional `push`), and `‹...›` an expression the audit shows as written.");
  out.push("");
  out.push("Not covered: `src/storage/transfer.ts` (`conveyor export` / `import`, an operator's copy of the whole database, every tenant, by design) and the migrations' DDL (`src/storage/migrations.ts`, `src/storage/postgres/migrations.ts`).");
  out.push("");
  out.push("## Summary");
  out.push("");
  out.push(`| Backend | ${VERDICTS.join(" | ")} | total |`);
  out.push(`|---|${VERDICTS.map(() => "---:").join("|")}|---:|`);
  for (const backend of ["sqlite", "postgres"] as const) {
    const mine = result.statements.filter((s) => s.backend === backend);
    out.push(`| ${backend} | ${VERDICTS.map((v) => mine.filter((s) => s.verdict === v).length).join(" | ")} | ${mine.length} |`);
  }
  out.push("");
  out.push(`Gaps: ${result.gaps.length}. Stale exemptions: ${result.stale.length}. Stray SQL literals: ${result.stray.length}.`);
  out.push("");
  out.push("### Statements per table");
  out.push("");
  out.push("| Table | sqlite | postgres |");
  out.push("|---|---|---|");
  for (const table of ALL_TABLES) {
    const col = (backend: Backend) => {
      const mine = result.statements.filter((s) => s.backend === backend && s.tables.includes(table));
      return VERDICTS.filter((v) => mine.some((s) => s.verdict === v))
        .map((v) => `${v} ${mine.filter((s) => s.verdict === v).length}`)
        .join(", ") || "-";
    };
    out.push(`| \`${table}\` | ${col("sqlite")} | ${col("postgres")} |`);
  }
  out.push("");
  for (const backend of ["sqlite", "postgres"] as const) {
    out.push(`## ${backend === "sqlite" ? "SQLite" : "PostgreSQL"} (\`${STORE_FILES[backend]}\`)`);
    out.push("");
    const mine = result.statements.filter((s) => s.backend === backend);
    for (const cls of [...new Set(mine.map((s) => s.cls))]) {
      out.push(`### ${cls}`);
      out.push("");
      out.push("| Statement | Tables | Tenant condition | SQL |");
      out.push("|---|---|---|---|");
      for (const s of mine.filter((x) => x.cls === cls)) {
        out.push(`| \`${s.method}#${s.id.split("#")[1]}\` | ${s.tables.join(", ") || "-"} | **${s.verdict}**: ${cell(s.note)} | \`${cell(s.sql)}\` |`);
      }
      out.push("");
    }
    const fw = result.forwarders.filter((f) => f.backend === backend);
    if (fw.length > 0) {
      out.push("Helpers that pass their caller's SQL on (their callers' statements are listed above):");
      out.push("");
      for (const f of fw) out.push(`- \`${f.at}\`: \`${f.call}\``);
      out.push("");
    }
  }
  if (result.gaps.length + result.stale.length + result.stray.length > 0) {
    out.push("## Problems");
    out.push("");
    for (const g of result.gaps) out.push(`- gap: \`${g.backend} ${g.id}\` (line ${g.line}): ${g.note}`);
    for (const e of result.stale) out.push(`- stale exemption: \`${e.backend} ${e.at}\``);
    for (const s of result.stray) out.push(`- stray SQL: \`${s.backend} ${s.at}\` (line ${s.line}): \`${s.text}\``);
    out.push("");
  }
  return out.join("\n");
}

function problems(result: AuditResult): string[] {
  return [
    ...result.gaps.map((g) => `gap: ${g.backend} ${g.id} (${g.file}:${g.line}): ${g.note}\n    ${g.sql}`),
    ...result.stale.map((e) => `stale exemption: ${e.backend} ${e.at} (no statement there needs it)`),
    ...result.stray.map((s) => `stray SQL literal: ${s.backend} ${s.at} (line ${s.line}): ${s.text}`),
  ];
}

export { problems };

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const result = audit();
  const report = renderReport(result);
  const check = process.argv.includes("--check");
  const issues = problems(result);
  if (check) {
    let current = "";
    try {
      current = readFileSync(REPORT_PATH, "utf8");
    } catch {
      // missing: outdated
    }
    if (current !== report) issues.push(`${relative(process.cwd(), REPORT_PATH)} is out of date: run npm run audit:sql`);
  } else {
    writeFileSync(REPORT_PATH, report);
    console.log(`wrote ${relative(process.cwd(), REPORT_PATH)}`);
  }
  const counts = VERDICTS.map((v) => `${v} ${result.statements.filter((s) => s.verdict === v).length}`).join(", ");
  console.log(`${result.statements.length} statements: ${counts}`);
  for (const i of issues) console.error(i);
  process.exitCode = issues.length > 0 ? 1 : 0;
}
