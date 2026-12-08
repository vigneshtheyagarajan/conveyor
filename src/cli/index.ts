#!/usr/bin/env node
import { createReadStream, createWriteStream, existsSync, fchmodSync, openSync, readFileSync, realpathSync, type WriteStream } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { Broker } from "../broker/broker.js";
import { Maintenance } from "../broker/maintenance.js";
import { loadConfig } from "../core/config.js";
import { Conveyor } from "../core/conveyor.js";
import { createLogger } from "../core/logger.js";
import { JOB_STATES, type FailurePolicy, type Flow, type FlowRequest, type JobState, type Scope } from "../core/types.js";
import { createRuntime } from "../runtime.js";
import { Scheduler } from "../scheduler/scheduler.js";
import { chooseStore, createStore } from "../storage/create-store.js";
import type { PostgresStore } from "../storage/postgres/postgres-store.js";
import { exportSqlite, ImportMismatch, importPostgres, type ImportReport } from "../storage/transfer.js";
import { SqliteStore } from "../storage/sqlite-store.js";
import { createSystemToken, createToken, revokeToken, rotateToken } from "../api/auth.js";
import { NotFoundError, ValidationError } from "../core/errors.js";
import { DEFAULT_TENANT, tenantId, type TenantId, type TenantJobLogCaps, type TenantQuotas } from "../core/tenant.js";
import { AUDIT_ACTIONS, type AuditAction, type AuditActor, type AuditInput } from "../core/types.js";
import { HandlerRegistry } from "../worker/handlers.js";
import { Worker } from "../worker/worker.js";
import { EventSequencer } from "../events/sequencer.js";
import { cliJson, print, table } from "./output.js";
import { followLogs, printLogs, printSummary, type LogsOutput } from "./logs.js";
import { parseJobLogFilters, type JobLogFilterText } from "../core/job-logs.js";

const HELP = `conveyor - background job queue

Usage: conveyor <command> [options]

Server
  migrate [--status] [--dry-run]        create or upgrade the database; --status shows applied
                                        and pending migrations, --dry-run what would run
  serve                                 run API, scheduler, reaper and webhooks
  worker --handlers <file> --queues a,b [--concurrency n]

Jobs
  enqueue <queue> <name> [--payload json] [--delay ms] [--priority n] [--unique key]
          [--depends-on id,id] [--on-failure fail|ignore|continue] [--traceparent value]
  jobs [--queue q] [--state s] [--limit n]
  job <id>                              show a job and its history
  cancel <id>
  retry <id>

Job logs (what handlers wrote with ctx.log)
  logs <id> [--attempt n] [--min-level debug|info|warn|error] [--limit n] [--json]
                                        print a job's log lines (all, or the first --limit);
                                        --json: one JSON object per line
  logs <id> --follow [--attempt n] [--min-level level] [--json]
                                        print them, then new ones as they come, until no more
                                        can (the job finished, or --attempt is over); Ctrl-C stops
  logs-summary <id> [--json]            lines per level, dropped and pruned lines, bytes against
                                        each cap, first and last line's times

Flows
  flow-submit <file.json>               submit a flow ({"jobs": [...]}); - reads stdin
  flow <id>                             show a flow's status and jobs
  flow-cancel <id>                      cancel a flow's unfinished jobs

Moving to PostgreSQL
  export [--out file]                   write the SQLite database (--db / CONVEYOR_DB) to a file
                                        (default: stdout), streamed
  import <file|->                       load an export into the (empty) PostgreSQL schema of
                                        CONVEYOR_DATABASE_URL, in one transaction, and verify it
  import <file|-> --verify-only         compare an import with its export, changing nothing

Queues
  queues                                list queues with counts
  pause <queue> | resume <queue>
  queue-set <queue> [--concurrency n] [--rate-max n] [--rate-interval ms] [--max-attempts n]
  dlq <queue> [--retry]                 list (or retry) dead jobs

Schedules
  schedules
  schedule-add <name> --queue q --job name --cron "expr" [--tz zone] [--payload json] [--skip-overlap]
  schedule-rm <id>

Tenants (every job, queue, schedule, webhook and token belongs to one; existing data is "default")
  tenants [list]
  tenants create <id> [--name "Display name"] [--max-jobs n ...]
                                        ids: a-z, 0-9, "_" and "-", at most 63; quota options
                                        as for tenants quota
  tenants suspend <id> | tenants resume <id>    a suspended tenant's tokens get 403
  tenants quota <id> [--max-jobs n] [--max-schedules n] [--max-webhooks n] [--max-tokens n]
                     [--max-enqueue-rate n]    limits (a number, or unlimited); unset: unlimited
  tenants usage <id>                          counts against the quotas
  tenants log-caps <id> [--line-bytes n] [--attempt-bytes n] [--job-bytes n] [--tenant-bytes n]
                                        the tenant's own job log caps (a number of bytes, or
                                        default: the server's CONVEYOR_JOB_LOG_MAX_* setting);
                                        without options: show them

Audit log
  audit [--tenant id] [--limit n] [--action name]
                                        a tenant's audit log (default: the default tenant),
                                        newest first (default 50); actions: token.create, ...

Tokens (the API refuses every request until a token exists: create the first one here)
  tokens create <name> --scopes jobs:read,jobs:write,workers,metrics,admin [--tenant id] [--expires-in 30d]
  tokens create <name> --system [--expires-in 30d]
                                        a system token: manages tenants and mints their tokens
                                        through /v1/tenants, and can't touch any tenant's jobs
  tokens [list] [--tenant id | --system]
  tokens revoke <id> [--tenant id | --system]
  token-create <name> --scopes ... [--expires-in 30d]   (as tokens create)
  token-rotate <id> [--grace 1h] [--expires-in 30d]
                                        a new secret for the token (same name and scopes); the
                                        old one keeps working for --grace (default: stops now)
  token-revoke <id>
  (durations: a number with s, m, h or d)

Global options
  --db <path>     SQLite database file (default $CONVEYOR_DB or ./conveyor.db)
  --tenant <id>   the tenant a command works in (default: default), for every command that
                  reads or changes a tenant's jobs, queues, schedules or tokens; refused by
                  serve, migrate, export, import and tenants

PostgreSQL: set CONVEYOR_DATABASE_URL=postgres://... (needs the "pg" package; --db is then an
error). CONVEYOR_DATABASE_SCHEMA picks the schema (default conveyor).
  --json          machine-readable output
`;

/** Run the CLI. Returns the process exit code; errors are reported on stderr. */
export async function main(argv: string[]): Promise<number> {
  try {
    return await run(argv);
  } catch (err) {
    process.stderr.write(`error: ${err instanceof Error ? err.message : String(err)}\n`);
    if (err instanceof UsageError) process.stderr.write("run `conveyor --help` for usage\n");
    return 1;
  }
}

async function run(argv: string[]): Promise<number> {
  const { values, positionals } = parseArgs({
    args: argv,
    allowPositionals: true,
    options: {
      db: { type: "string" },
      json: { type: "boolean", default: false },
      help: { type: "boolean", short: "h", default: false },
      payload: { type: "string" },
      delay: { type: "string" },
      priority: { type: "string" },
      unique: { type: "string" },
      "depends-on": { type: "string" },
      "on-failure": { type: "string" },
      traceparent: { type: "string" },
      queue: { type: "string" },
      queues: { type: "string" },
      state: { type: "string" },
      limit: { type: "string" },
      handlers: { type: "string" },
      concurrency: { type: "string" },
      "rate-max": { type: "string" },
      "rate-interval": { type: "string" },
      "max-attempts": { type: "string" },
      retry: { type: "boolean", default: false },
      status: { type: "boolean", default: false },
      out: { type: "string" },
      "verify-only": { type: "boolean", default: false },
      "dry-run": { type: "boolean", default: false },
      job: { type: "string" },
      cron: { type: "string" },
      tz: { type: "string" },
      "skip-overlap": { type: "boolean", default: false },
      scopes: { type: "string" },
      "expires-in": { type: "string" },
      grace: { type: "string" },
      port: { type: "string" },
      host: { type: "string" },
      tenant: { type: "string" },
      system: { type: "boolean", default: false },
      name: { type: "string" },
      "max-jobs": { type: "string" },
      "max-schedules": { type: "string" },
      "max-webhooks": { type: "string" },
      "max-tokens": { type: "string" },
      "max-enqueue-rate": { type: "string" },
      "line-bytes": { type: "string" },
      "attempt-bytes": { type: "string" },
      "job-bytes": { type: "string" },
      "tenant-bytes": { type: "string" },
      action: { type: "string" },
      attempt: { type: "string" },
      "min-level": { type: "string" },
      follow: { type: "boolean", default: false },
    },
  });

  const [command, ...args] = positionals;
  if (values.help) {
    process.stdout.write(HELP);
    return 0;
  }
  if (!command) {
    process.stdout.write(HELP);
    return 1;
  }

  const json = values.json!;
  const port = int(values.port, "--port", { min: 0, max: 65535 });
  const overrides = {
    ...(values.db ? { dbPath: values.db } : {}),
    ...(port !== undefined ? { port } : {}),
    ...(values.host ? { host: values.host } : {}),
  };

  if (command === "serve") {
    if (values.tenant !== undefined) throw new UsageError("--tenant doesn't apply to serve: the API serves every tenant, each request in its token's");
    const runtime = await createRuntime(overrides);
    await runtime.start();
    await waitForSignal();
    runtime.logger.info("shutting down");
    await runtime.stop();
    return 0;
  }

  // --tenant: the tenant a command that works on a tenant's rows uses (default: the default
  // tenant). The commands that work on the whole database, or on tenants, don't take it.
  const tokensSub = command === "tokens" ? (args[0] ?? "list") : undefined;
  const systemWide = ["migrate", "export", "import", "tenants"].includes(command) || (command === "tokens" && values.system);
  if (values.tenant !== undefined && systemWide) {
    throw new UsageError(`--tenant doesn't apply to ${command}${values.system ? " --system" : ""}: it works on ${command === "tenants" || values.system ? "tenants, not in one" : "the whole database"}`);
  }
  if (values.system && !(command === "tokens")) throw new UsageError("--system only applies to tokens");
  let tenant: TenantId = DEFAULT_TENANT;
  try {
    if (values.tenant !== undefined) tenant = tenantId(values.tenant);
  } catch (err) {
    throw new UsageError(`--tenant: ${(err as ValidationError).message}`);
  }

  const config = loadConfig(process.env, overrides);
  const logger = createLogger(command === "worker" ? config.logLevel : "warn");
  const dbPathGiven = values.db !== undefined;
  if (command === "migrate" && (values.status || values["dry-run"])) return migrateReport(config, { dbPathGiven, dryRun: values["dry-run"]!, json, logger });
  if (command === "export") return exportCommand(config, { dbPathGiven, out: values.out });
  if (command === "import") return importCommand(config, { file: args[0], verifyOnly: values["verify-only"]!, json, logger });
  const { store, choice } = await createStore(config, { dbPathGiven, env: process.env, logger });
  const conveyor = new Conveyor({ store, config, logger, tenant });
  try {
    // `conveyor migrate` migrates whatever CONVEYOR_AUTO_MIGRATE says: that is what it is for.
    if (command === "migrate") await store.migrate();
    else await conveyor.init();
    // A tenant that doesn't exist (or is suspended) is refused before anything is done.
    // audit reads a tenant's log as the system does: a suspended tenant's too.
    if (!systemWide && command !== "audit") await store.assertTenant(tenant);
  } catch (err) {
    await store.close();
    throw err;
  }
  const num = (flag: keyof typeof values, opts?: { min?: number }) => int(values[flag] as string | undefined, `--${flag}`, opts);
  const need = (v: string | undefined, what: string) => {
    if (!v) throw new UsageError(`${what} is required`);
    return v;
  };

  try {
    switch (command) {
      case "migrate":
        print(json ? { backend: choice.backend, location: choice.location, version: (await store.migrationStatus()).version } : `database ready at ${choice.location}`, json);
        return 0;

      case "worker": {
        const concurrency = num("concurrency", { min: 1 }) ?? 1;
        const handlers = await HandlerRegistry.fromModule(need(values.handlers, "--handlers"));
        const queues = need(values.queues, "--queues").split(",").map((q) => q.trim());
        const broker = new Broker(conveyor);
        const maintenance = new Maintenance(conveyor);
        const sequencer = new EventSequencer(conveyor);
        const worker = new Worker(broker, { queues, handlers, concurrency });
        logger.info("database ready", { backend: choice.backend, location: choice.location });
        maintenance.start();
        sequencer.start();
        worker.start();
        await waitForSignal();
        await worker.stop();
        await maintenance.stop();
        await sequencer.stop();
        return 0;
      }

      case "enqueue": {
        const [queue, name] = args;
        const job = await conveyor.enqueue({
          queue: need(queue, "queue"),
          name: need(name, "job name"),
          payload: values.payload ? JSON.parse(values.payload) : null,
          delayMs: num("delay", { min: 0 }),
          priority: num("priority"),
          uniqueKey: values.unique,
          dependsOn: values["depends-on"]
            ?.split(",")
            .map((id) => id.trim())
            .filter(Boolean)
            .map((jobId) => ({ jobId, onFailure: (values["on-failure"] ?? "fail") as FailurePolicy })),
          // W3C trace context for the job; an invalid value is ignored (the job has none).
          ...(values.traceparent !== undefined ? { traceparent: values.traceparent } : {}),
        });
        print(json ? job : `enqueued ${job.id} (${job.state})`, json);
        return 0;
      }

      case "jobs": {
        if (values.state !== undefined && !JOB_STATES.includes(values.state as JobState)) {
          throw new UsageError(`--state must be one of ${JOB_STATES.join(", ")}; got "${values.state}"`);
        }
        const page = await conveyor.listJobs({
          queue: values.queue,
          state: values.state as JobState | undefined,
          limit: num("limit", { min: 1 }) ?? 20,
        });
        print(json ? page : table(page.items as never, ["id", "queue", "name", "state", "attempts", "runAt", "lastError"]), json);
        return 0;
      }

      case "job": {
        const id = need(args[0], "job id");
        const job = await conveyor.getJob(id);
        const events = await conveyor.jobEvents(id);
        if (json) print({ job, events }, true);
        else {
          print(cliJson(job), false);
          print(table(events as never, ["at", "type", "data"]), false);
        }
        return 0;
      }

      case "logs": {
        const id = need(args[0], "job id");
        // The HTTP route's parser: both take and refuse the same filters (plain positive numbers, exact levels).
        const filters = logFilters({ attempt: values.attempt, minLevel: values["min-level"], limit: values.limit });
        const opts = { attempt: filters.attempt, minLevel: filters.minLevel, json };
        const io: LogsOutput = { out: (text) => process.stdout.write(text + "\n"), err: (text) => process.stderr.write(text + "\n") };
        if (!values.follow) {
          await printLogs(conveyor, id, { ...opts, limit: filters.limit }, io);
          return 0;
        }
        if (values.limit !== undefined) throw new UsageError("--limit doesn't apply to --follow: it prints every line until the log is complete");
        // Ctrl-C (or SIGTERM) stops following: the wait in progress ends, the store is closed.
        const stop = new AbortController();
        const onSignal = () => stop.abort();
        process.once("SIGINT", onSignal);
        process.once("SIGTERM", onSignal);
        try {
          const how = await followLogs(conveyor, id, opts, io, { signal: stop.signal });
          // Stopped by a signal: 130, as a shell reports a process ended by Ctrl-C.
          return how === "complete" ? 0 : 130;
        } finally {
          process.off("SIGINT", onSignal);
          process.off("SIGTERM", onSignal);
        }
      }

      case "logs-summary": {
        await printSummary(conveyor, need(args[0], "job id"), json, { out: (text) => process.stdout.write(text + "\n"), err: (text) => process.stderr.write(text + "\n") });
        return 0;
      }

      case "cancel": {
        const job = await conveyor.cancel(need(args[0], "job id"));
        print(json ? job : "cancelled", json);
        return 0;
      }

      case "retry": {
        const job = await conveyor.retry(need(args[0], "job id"));
        print(json ? job : "requeued", json);
        return 0;
      }

      case "flow-submit": {
        const file = need(args[0], "flow file");
        let parsed: unknown;
        try {
          parsed = JSON.parse(file === "-" ? readFileSync(0, "utf8") : readFileSync(file, "utf8"));
        } catch (err) {
          throw new UsageError(`could not read flow from ${file}: ${(err as Error).message}`);
        }
        const flow = await conveyor.enqueueFlow((Array.isArray(parsed) ? { jobs: parsed } : parsed) as FlowRequest);
        print(json ? flow : `flow ${flow.id} (${flow.status})\n${flowTable(flow)}`, json);
        return 0;
      }

      case "flow": {
        const flow = await conveyor.getFlow(need(args[0], "flow id"));
        print(json ? flow : `flow ${flow.id} (${flow.status})\n${flowTable(flow)}`, json);
        return 0;
      }

      case "flow-cancel": {
        const id = need(args[0], "flow id");
        const before = await conveyor.getFlow(id);
        const flow = await conveyor.cancelFlow(id);
        const cancelled = flow.counts.cancelled - before.counts.cancelled;
        print(json ? flow : `cancelled ${cancelled} job${cancelled === 1 ? "" : "s"}`, json);
        return 0;
      }

      case "queues": {
        const queues = await conveyor.listQueues();
        const rows = queues.map((q) => ({ name: q.name, paused: q.paused, ...q.counts, concurrency: q.concurrency }));
        print(json ? queues : table(rows, ["name", "paused", "blocked", "waiting", "delayed", "active", "completed", "dead", "concurrency"]), json);
        return 0;
      }

      case "pause":
        await conveyor.pause(need(args[0], "queue"), CLI_ACTOR);
        print("paused", json);
        return 0;

      case "resume":
        await conveyor.resume(need(args[0], "queue"), CLI_ACTOR);
        print("resumed", json);
        return 0;

      case "queue-set": {
        const patch = Object.fromEntries(
          Object.entries({
            concurrency: num("concurrency", { min: 0 }),
            rateLimitMax: num("rate-max", { min: 0 }),
            rateLimitIntervalMs: num("rate-interval", { min: 0 }),
            defaultMaxAttempts: num("max-attempts", { min: 1 }),
          }).filter(([, v]) => v !== undefined),
        );
        print(await conveyor.updateQueue(need(args[0], "queue"), patch, CLI_ACTOR), json);
        return 0;
      }

      case "dlq": {
        const queue = need(args[0], "queue");
        if (values.retry) {
          const res = await conveyor.retryDead(queue);
          const lines = [`retried ${res.retried} jobs`, ...res.skipped.map((s) => `skipped ${s.jobId}: ${s.error}`)];
          print(json ? res : lines.join("\n"), json);
          return 0;
        }
        const page = await conveyor.listJobs({ queue, state: "dead", limit: num("limit", { min: 1 }) ?? 50 });
        print(json ? page : table(page.items as never, ["id", "name", "attempts", "finishedAt", "lastError"]), json);
        return 0;
      }

      case "schedules": {
        const list = await new Scheduler(conveyor).list();
        print(json ? list : table(list as never, ["id", "name", "cron", "timezone", "queue", "jobName", "enabled", "nextRunAt"]), json);
        return 0;
      }

      case "schedule-add": {
        const s = await new Scheduler(conveyor).create({
          name: need(args[0], "schedule name"),
          queue: need(values.queue, "--queue"),
          jobName: need(values.job, "--job"),
          cron: need(values.cron, "--cron"),
          timezone: values.tz,
          payload: values.payload ? JSON.parse(values.payload) : null,
          overlap: values["skip-overlap"] ? "skip" : "allow",
        }, CLI_ACTOR);
        print(json ? s : `created ${s.id}; next run ${new Date(s.nextRunAt).toISOString()}`, json);
        return 0;
      }

      case "schedule-rm":
        await new Scheduler(conveyor).remove(need(args[0], "schedule id"), CLI_ACTOR);
        print("removed", json);
        return 0;

      case "token-create": {
        const scopes = need(values.scopes, "--scopes").split(",") as Scope[];
        const now = Date.now();
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const { token, secret } = await createToken(conveyor.store, need(args[0], "token name"), scopes, now, {
          actor: CLI_ACTOR,
          expiresAt: expiresIn === undefined ? null : now + expiresIn,
        });
        const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
        print(json ? { id: token.id, secret, expiresAt: token.expiresAt } : `token ${token.id}\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`, json);
        return 0;
      }

      case "tokens": {
        // tokens [list] | tokens create <name> ... | tokens revoke <id>; --system for system tokens.
        const sub = tokensSub!;
        const rest = sub === args[0] ? args.slice(1) : args;
        const now = Date.now();
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const expiresAt = expiresIn === undefined ? null : now + expiresIn;
        if (sub === "list") {
          if (values.system) {
            const tokens = (await store.listSystemTokens()).map(({ hash: _h, ...t }) => t);
            print(json ? tokens : table(tokens, ["id", "name", "createdAt", "lastUsedAt", "expiresAt", "revokedAt"]), json);
          } else {
            const tokens = (await conveyor.store.listTokens()).map(({ hash: _h, ...t }) => t);
            print(json ? tokens : table(tokens, ["id", "name", "scopes", "createdAt", "lastUsedAt", "expiresAt", "revokedAt", "replacedBy"]), json);
          }
          return 0;
        }
        if (sub === "create") {
          const name = need(rest[0], "token name");
          if (values.system) {
            if (values.scopes !== undefined) throw new UsageError("a system token has no scopes: it manages tenants and mints their tokens, nothing else");
            const { token, secret } = await createSystemToken(store, name, now, { expiresAt });
            const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
            print(json ? { id: token.id, kind: "system", secret, expiresAt: token.expiresAt } : `system token ${token.id}\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`, json);
            return 0;
          }
          const scopes = need(values.scopes, "--scopes").split(",") as Scope[];
          const { token, secret } = await createToken(conveyor.store, name, scopes, now, { expiresAt, actor: CLI_ACTOR });
          const expiry = token.expiresAt === null ? "" : `\nexpires ${new Date(token.expiresAt).toISOString()}`;
          print(
            json ? { id: token.id, tenantId: token.tenantId, secret, expiresAt: token.expiresAt } : `token ${token.id} (tenant ${token.tenantId})\nsecret ${secret}${expiry}\n(store the secret now; it is not shown again)`,
            json,
          );
          return 0;
        }
        if (sub === "revoke") {
          const id = need(rest[0], "token id");
          if (values.system) {
            if (!(await store.revokeSystemToken(id, now))) throw new NotFoundError(`system token ${id} not found`);
          } else await revokeToken(conveyor.store, id, now, CLI_ACTOR);
          print("revoked", json);
          return 0;
        }
        throw new UsageError(`unknown tokens command ${sub}: use list, create or revoke`);
      }

      case "audit": {
        // The audit log of one tenant (--tenant, default: the default tenant), newest first, read as
        // the system does (a suspended tenant's too). Ids only: the log holds no secrets.
        if (!(await store.getTenant(tenant))) throw new NotFoundError(`tenant ${tenant} not found`);
        const action = values.action as AuditAction | undefined;
        if (action !== undefined && !AUDIT_ACTIONS.includes(action)) throw new UsageError(`--action must be one of ${AUDIT_ACTIONS.join(", ")}; got "${action}"`);
        const page = await store.listAudit({ tenantId: tenant, action, limit: num("limit", { min: 1 }) ?? 50 });
        const rows = page.items.map((e) => ({
          id: e.id,
          at: new Date(e.at).toISOString(),
          actor: e.actor.kind,
          tokenId: e.actor.tokenId,
          action: e.action,
          target: e.targetId,
          requestId: e.requestId,
        }));
        print(json ? rows : table(rows, ["id", "at", "actor", "tokenId", "action", "target", "requestId"]), json);
        return 0;
      }

      case "tenants": {
        // tenants [list] | create <id> [--name n] [quotas] | suspend <id> | resume <id> | quota <id> ... | usage <id>
        const sub = args[0] ?? "list";
        const now = Date.now();
        if (sub === "list") {
          const tenants = await store.listTenants();
          print(json ? tenants : table(tenants.map((t) => ({ ...t, createdAt: new Date(t.createdAt).toISOString(), updatedAt: new Date(t.updatedAt).toISOString() })), ["id", "name", "status", "createdAt", "updatedAt"]), json);
          return 0;
        }
        const raw = need(args[1], "tenant id");
        let id: TenantId;
        try {
          id = tenantId(raw);
        } catch (err) {
          throw new UsageError((err as ValidationError).message);
        }
        const entry = (action: AuditInput["action"]): AuditInput => ({ actor: CLI_ACTOR, action, targetId: id, at: now });
        if (sub === "create") {
          await store.insertTenant(
            { id, name: values.name ?? id, status: "active", createdAt: now, updatedAt: now, quotas: quotaOptions(values), jobLogCaps: logCapOptions(values) },
            entry("tenant.create"),
          );
          print(json ? await store.getTenant(id) : `created tenant ${id}`, json);
          return 0;
        }
        if (sub === "suspend" || sub === "resume") {
          if (!(await store.setTenantStatus(id, sub === "suspend" ? "suspended" : "active", now, entry(sub === "suspend" ? "tenant.suspend" : "tenant.resume")))) {
            throw new NotFoundError(`tenant ${id} not found`);
          }
          print(json ? await store.getTenant(id) : sub === "suspend" ? `suspended tenant ${id}` : `resumed tenant ${id}`, json);
          return 0;
        }
        if (sub === "quota") {
          const quotas = quotaOptions(values);
          if (Object.keys(quotas).length === 0) {
            throw new UsageError("tenants quota needs at least one of --max-jobs, --max-schedules, --max-webhooks, --max-tokens, --max-enqueue-rate (a number, or unlimited)");
          }
          const updated = await store.updateTenant(id, { quotas }, now, [entry("tenant.quota")]);
          if (!updated) throw new NotFoundError(`tenant ${id} not found`);
          const show = (v: number | null) => (v === null ? "unlimited" : String(v));
          print(
            json
              ? updated
              : `tenant ${id} quotas: max jobs ${show(updated.quotas.maxUnfinishedJobs)}, max schedules ${show(updated.quotas.maxSchedules)}, max webhooks ${show(updated.quotas.maxWebhooks)}, max tokens ${show(updated.quotas.maxTokens)}, max enqueue rate ${show(updated.quotas.maxEnqueuePerMinute)}/min`,
            json,
          );
          return 0;
        }
        if (sub === "log-caps") {
          const caps = logCapOptions(values);
          const current = await store.getTenant(id);
          if (!current) throw new NotFoundError(`tenant ${id} not found`);
          // The event goes to the log (other processes see it there); nothing listens in this one.
          const updated = Object.keys(caps).length === 0 ? current : (await store.setTenantJobLogCaps(id, caps, now, entry("tenant.log_caps")))!.tenant;
          const server = { lineBytes: config.jobLogMaxLineBytes, attemptBytes: config.jobLogMaxAttemptBytes, jobBytes: config.jobLogMaxJobBytes, tenantBytes: config.jobLogMaxTenantBytes };
          const show = (name: keyof typeof server) => {
            const own = updated.jobLogCaps[name];
            return own === null ? `${server[name]} (server's setting)` : `${own}`;
          };
          print(
            json
              ? { tenant: id, jobLogCaps: updated.jobLogCaps, server }
              : `tenant ${id} job log caps (bytes): line ${show("lineBytes")}, attempt ${show("attemptBytes")}, job ${show("jobBytes")}, tenant ${show("tenantBytes")}`,
            json,
          );
          return 0;
        }
        if (sub === "usage") {
          const tenant = await store.getTenant(id);
          if (!tenant) throw new NotFoundError(`tenant ${id} not found`);
          const usage = await store.tenantUsage(id, now);
          print(json ? { tenant: id, quotas: tenant.quotas, usage } : table(usageRows(tenant.quotas, usage), ["quota", "used", "limit"]), json);
          return 0;
        }
        throw new UsageError(`unknown tenants command ${sub}: use list, create, suspend, resume, quota, log-caps or usage`);
      }

      case "token-rotate": {
        const now = Date.now();
        const grace = duration(values.grace, "--grace");
        const expiresIn = duration(values["expires-in"], "--expires-in");
        const { token, secret, previous } = await rotateToken(conveyor.store, need(args[0], "token id"), now, {
          actor: CLI_ACTOR,
          graceSeconds: grace === undefined ? 0 : Math.ceil(grace / 1000),
          ...(expiresIn === undefined ? {} : { expiresAt: now + expiresIn }),
        });
        const until = previous.expiresAt === null ? "" : new Date(previous.expiresAt).toISOString();
        print(
          json
            ? { id: token.id, secret, expiresAt: token.expiresAt, previous: { id: previous.id, expiresAt: previous.expiresAt } }
            : `token ${token.id}\nsecret ${secret}\n(store the secret now; it is not shown again)\nold token ${previous.id} stops working at ${until}`,
          json,
        );
        return 0;
      }

      case "token-revoke": {
        const id = need(args[0], "token id");
        await revokeToken(conveyor.store, id, Date.now(), CLI_ACTOR);
        print("revoked", json);
        return 0;
      }

      default:
        throw new UsageError(`unknown command ${command}`);
    }
  } finally {
    await store.close();
  }
}

class UsageError extends Error {}

/** Changes made from the CLI: an operator with database access, no token. */
const CLI_ACTOR: AuditActor = { kind: "cli", tokenId: null, requestId: null };

/** The job log cap options given (a number of bytes, or "default": the server's setting). */
function logCapOptions(values: Record<string, unknown>): Partial<TenantJobLogCaps> {
  const flags: [string, keyof TenantJobLogCaps][] = [
    ["line-bytes", "lineBytes"],
    ["attempt-bytes", "attemptBytes"],
    ["job-bytes", "jobBytes"],
    ["tenant-bytes", "tenantBytes"],
  ];
  const out: Partial<TenantJobLogCaps> = {};
  for (const [flag, key] of flags) {
    const raw = values[flag] as string | undefined;
    if (raw === undefined) continue;
    out[key] = raw.trim().toLowerCase() === "default" ? null : int(raw, `--${flag}`, { min: 1 })!;
  }
  return out;
}

/** The quota options given (a number, or "unlimited" for none). */
function quotaOptions(values: Record<string, unknown>): Partial<TenantQuotas> {
  const flags: [string, keyof TenantQuotas][] = [
    ["max-jobs", "maxUnfinishedJobs"],
    ["max-schedules", "maxSchedules"],
    ["max-webhooks", "maxWebhooks"],
    ["max-tokens", "maxTokens"],
    ["max-enqueue-rate", "maxEnqueuePerMinute"],
  ];
  const out: Partial<TenantQuotas> = {};
  for (const [flag, key] of flags) {
    const raw = values[flag] as string | undefined;
    if (raw === undefined) continue;
    out[key] = raw.trim() === "unlimited" ? null : int(raw, `--${flag}`, { min: 0 })!;
  }
  return out;
}

/** A tenant's usage against its quotas, as table rows. */
function usageRows(q: TenantQuotas, u: { unfinishedJobs: number; schedules: number; webhooks: number; tokens: number; enqueuesLastMinute: number }) {
  const limit = (v: number | null) => (v === null ? "unlimited" : v);
  return [
    { quota: "unfinished jobs", used: u.unfinishedJobs, limit: limit(q.maxUnfinishedJobs) },
    { quota: "schedules", used: u.schedules, limit: limit(q.maxSchedules) },
    { quota: "webhooks", used: u.webhooks, limit: limit(q.maxWebhooks) },
    { quota: "tokens", used: u.tokens, limit: limit(q.maxTokens) },
    { quota: "enqueues in the last minute", used: u.enqueuesLastMinute, limit: limit(q.maxEnqueuePerMinute) },
  ];
}

/**
 * `conveyor migrate --status` and `--dry-run`: where the schema stands, and what `conveyor
 * migrate` would run, changing nothing. A SQLite file is opened read-only, and one that doesn't
 * exist yet isn't created. Exits 1 if migrate would refuse the database.
 */
async function migrateReport(
  config: ReturnType<typeof loadConfig>,
  opts: { dbPathGiven: boolean; dryRun: boolean; json: boolean; logger: ReturnType<typeof createLogger> },
): Promise<number> {
  const choice = chooseStore(config, { dbPathGiven: opts.dbPathGiven, env: process.env });
  for (const w of choice.warnings) opts.logger.warn(w);
  const missing = choice.backend === "sqlite" && !existsSync(config.dbPath);
  const { store } = missing
    ? { store: new SqliteStore(":memory:") }
    : await createStore(config, { dbPathGiven: opts.dbPathGiven, sqlite: { readOnly: true } });
  try {
    const status = await store.migrationStatus();
    // Whether the database (the SQLite file, the PostgreSQL schema) exists yet.
    const exists = !missing && (!("schemaExists" in store) || (await (store as { schemaExists(): Promise<boolean> }).schemaExists()));
    if (opts.json) {
      print({ backend: choice.backend, location: choice.location, exists, ...status }, true);
      return status.error ? 1 : 0;
    }
    const lines = [`${choice.backend} ${choice.location}${exists ? "" : " (does not exist yet)"}: schema version ${status.version}, this release: ${status.latest}`];
    if (!opts.dryRun) {
      lines.push("", "applied:");
      if (status.applied.length === 0) lines.push("  (none)");
      for (const m of status.applied) {
        const when = m.appliedAt === null ? "applied before history was kept" : new Date(m.appliedAt).toISOString();
        lines.push(`  ${String(m.version).padStart(3)}  ${m.name.padEnd(36)} ${m.checksum ?? m.expected ?? "?"}  ${m.status === "ok" ? when : `${m.status.toUpperCase()}: ${describeStatus(m)}`}`);
      }
      lines.push("", "pending:");
      if (status.pending.length === 0) lines.push("  (none)");
      for (const m of status.pending) lines.push(`  ${String(m.version).padStart(3)}  ${m.name.padEnd(36)} ${m.checksum}`);
    } else {
      if (status.pending.length === 0 && !status.error) lines.push("nothing to run: the schema is up to date");
      const unrecorded = status.applied.filter((m) => m.status === "unrecorded");
      if (unrecorded.length > 0) lines.push(`would record ${unrecorded.length} migration(s) applied before history was kept: ${unrecorded.map((m) => m.version).join(", ")}`);
      for (const m of status.pending) lines.push("", `-- migration ${m.version} (${m.name}), sha256 ${m.checksum}`, m.sql.trim());
    }
    if (status.error) lines.push("", `error: migrate would refuse this database: ${status.error}`);
    print(lines.join("\n"), false);
    return status.error ? 1 : 0;
  } finally {
    await store.close();
  }
}

/** What becomes of jobs that were running on the old database. */
const ACTIVE_JOBS_NOTE = (n: number) =>
  `${n} job${n === 1 ? " was" : "s were"} active (leased to a worker of the old database) when exported. ` +
  "They keep their leases; their workers can't reach the new database, so when a lease expires the reaper there ends it like a crashed worker's: " +
  "the job is retried after its backoff (the attempt counts) or, with no attempts left, dead. Stop every worker on the old database before exporting to avoid this.";

/** `conveyor export`: the SQLite database, streamed as JSON lines (see storage/transfer.ts). */
async function exportCommand(config: ReturnType<typeof loadConfig>, opts: { dbPathGiven: boolean; out?: string }): Promise<number> {
  if (chooseStore(config, { dbPathGiven: opts.dbPathGiven }).backend !== "sqlite") {
    throw new UsageError("export reads a SQLite database: unset CONVEYOR_DATABASE_URL and give the file with --db or CONVEYOR_DB");
  }
  if (!existsSync(config.dbPath)) throw new UsageError(`no SQLite database at ${config.dbPath}`);
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(config.dbPath, { readOnly: true });
  const out = opts.out && opts.out !== "-" ? privateFile(opts.out) : process.stdout;
  try {
    const footer = await exportSqlite(db, out);
    if (out !== process.stdout) await new Promise<void>((resolve, reject) => (out as WriteStream).end((err?: Error | null) => (err ? reject(err) : resolve())));
    const total = Object.values(footer.tables).reduce((n, t) => n + t.rows, 0);
    process.stderr.write(`exported ${total} rows from ${config.dbPath}: ${Object.entries(footer.tables).map(([t, s]) => `${t} ${s.rows}`).join(", ")}\n`);
    if (footer.activeJobs > 0) process.stderr.write(`warning: ${ACTIVE_JOBS_NOTE(footer.activeJobs)}\n`);
    return 0;
  } finally {
    db.close();
  }
}

/** `conveyor import`: an export into the PostgreSQL schema, in one transaction, verified. */
async function importCommand(
  config: ReturnType<typeof loadConfig>,
  opts: { file?: string; verifyOnly: boolean; json: boolean; logger: ReturnType<typeof createLogger> },
): Promise<number> {
  if (!opts.file) throw new UsageError("import needs the export file (or - for stdin)");
  if (chooseStore(config).backend !== "postgres") throw new UsageError("import writes to PostgreSQL: set CONVEYOR_DATABASE_URL");
  const input = opts.file === "-" ? process.stdin : createReadStream(opts.file);
  const { store } = await createStore(config, { logger: opts.logger });
  try {
    let report: ImportReport;
    try {
      report = await importPostgres(store as PostgresStore, input, { verifyOnly: opts.verifyOnly });
    } catch (err) {
      if (!(err instanceof ImportMismatch)) throw err;
      report = err.report;
    }
    if (opts.json) print(report, true);
    else {
      print(
        table(
          report.tables.map((t) => ({
            table: t.table,
            source: t.source.rows,
            target: t.target.rows,
            checksum: t.source.checksum === t.target.checksum ? `${t.target.checksum.slice(0, 16)}… same` : `DIFFERENT (source ${t.source.checksum.slice(0, 12)}…, target ${t.target.checksum.slice(0, 12)}…)`,
            ok: t.ok ? "ok" : "MISMATCH",
          })) as never,
          ["table", "source", "target", "checksum", "ok"],
        ),
        false,
      );
      if (!report.ok) process.stderr.write(`error: ${new ImportMismatch(report).message}\n`);
      else process.stdout.write(opts.verifyOnly ? "the target matches the export\n" : "imported and verified\n");
      if (report.activeJobs > 0 && !opts.verifyOnly) process.stderr.write(`note: ${ACTIVE_JOBS_NOTE(report.activeJobs)}\n`);
    }
    return report.ok ? 0 : 1;
  } finally {
    await store.close();
  }
}

function describeStatus(m: { status: string; checksum: string | null; expected: string | null }): string {
  if (m.status === "changed") return `this release's SQL has checksum ${m.expected}`;
  if (m.status === "unknown") return "this release doesn't have this migration";
  return "recorded by the next `conveyor migrate`";
}

/** A flow's jobs, with dependencies shown by key (or id, for jobs outside the flow). */
function flowTable(flow: Flow): string {
  const keyOf = new Map(flow.jobs.map((j) => [j.id, j.flowKey]));
  const rows = flow.jobs.map((j) => ({
    key: j.flowKey,
    id: j.id,
    queue: j.queue,
    name: j.name,
    state: j.state,
    dependsOn:
      flow.edges
        .filter((e) => e.childId === j.id)
        .map((e) => keyOf.get(e.parentId) ?? e.parentId)
        .join(",") || null,
  }));
  return table(rows, ["key", "id", "queue", "name", "state", "dependsOn"]);
}

/**
 * A file for writing that only its owner can read (mode 0600): an export holds webhook secrets and
 * token hashes. The mode is set on the open descriptor too, because open() only applies it to a
 * file it creates, and an existing file keeps its permissions.
 */
function privateFile(path: string): WriteStream {
  const fd = openSync(path, "w", 0o600);
  try {
    fchmodSync(fd, 0o600);
  } catch (err) {
    createWriteStream(path, { fd }).destroy();
    throw err;
  }
  return createWriteStream(path, { fd });
}

const DURATION_UNITS: Record<string, number> = { s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

/** A duration option ("90s", "15m", "12h", "30d") in ms. */
function duration(value: string | undefined, flag: string): number | undefined {
  if (value === undefined) return undefined;
  const m = /^(\d{1,9})([smhd])$/.exec(value.trim());
  if (!m) throw new UsageError(`${flag} must be a number followed by s, m, h or d (e.g. 30d), got "${value}"`);
  return Number(m[1]) * DURATION_UNITS[m[2]!]!;
}

/** Parse an integer option strictly: "abc", "", "1.5" and "1e3" are errors, not NaN or 0. */
/** The logs command's filters, parsed as the HTTP route parses them; an error names the flag. */
function logFilters(text: JobLogFilterText): ReturnType<typeof parseJobLogFilters> {
  try {
    return parseJobLogFilters(text);
  } catch (err) {
    if (!(err instanceof ValidationError)) throw err;
    const flags: Record<string, string> = { attempt: "--attempt", minLevel: "--min-level", limit: "--limit" };
    throw new UsageError(err.message.replace(/^(attempt|minLevel|limit)\b/, (k) => flags[k]!));
  }
}

function int(value: string | undefined, flag: string, opts: { min?: number; max?: number } = {}): number | undefined {
  if (value === undefined) return undefined;
  if (!/^-?\d+$/.test(value.trim())) throw new UsageError(`${flag} must be an integer, got "${value}"`);
  const n = Number(value);
  if (opts.min !== undefined && n < opts.min) throw new UsageError(`${flag} must be >= ${opts.min}, got ${n}`);
  if (opts.max !== undefined && n > opts.max) throw new UsageError(`${flag} must be <= ${opts.max}, got ${n}`);
  return n;
}

function waitForSignal(): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      process.off("SIGINT", done);
      process.off("SIGTERM", done);
      resolve();
    };
    process.on("SIGINT", done);
    process.on("SIGTERM", done);
  });
}

/** True when this file is the program being run (directly, or through the npm bin symlink). */
function isEntryPoint(): boolean {
  try {
    return process.argv[1] !== undefined && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url);
  } catch {
    return false;
  }
}

if (isEntryPoint()) {
  void main(process.argv.slice(2)).then((code) => process.exit(code));
}
