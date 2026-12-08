import type { ApiToken, AuditEntry, Flow, Job, LinkedJob, Schedule, Webhook, WebhookDelivery } from "../core/types.js";
import type { Tenant } from "../core/tenant.js";
import { prunedOf, type JobLogAttempt, type JobLogCaps, type JobLogLine, type JobLogPruned, type JobLogSummary } from "../core/job-logs.js";

const iso = (ms: number | null) => (ms == null ? null : new Date(ms).toISOString());

export function jobView(j: Job) {
  return {
    id: j.id,
    queue: j.queue,
    name: j.name,
    state: j.state,
    payload: j.payload,
    priority: j.priority,
    attempts: j.attempts,
    maxAttempts: j.maxAttempts,
    progress: j.progress,
    result: j.result,
    lastError: j.lastError,
    uniqueKey: j.uniqueKey,
    scheduleId: j.scheduleId,
    flowId: j.flowId,
    flowKey: j.flowKey,
    terminatedBy: j.terminatedBy,
    timeoutMs: j.timeoutMs,
    runAt: iso(j.runAt),
    createdAt: iso(j.createdAt),
    startedAt: iso(j.startedAt),
    finishedAt: iso(j.finishedAt),
    workerId: j.workerId,
    leaseExpiresAt: iso(j.leaseExpiresAt),
    traceparent: j.traceparent,
  };
}

/** A job log line: its place in the job's log, its attempt, and what the handler wrote. */
export function jobLogLineView(l: JobLogLine) {
  return { seq: l.seq, attempt: l.attempt, level: l.level, message: l.message, fields: l.fields, at: iso(l.at) };
}

/** What retention removed of a job's log (or of an attempt's), or null. */
export function jobLogPrunedView(p: JobLogPruned | null) {
  return p === null ? null : { at: iso(p.at), lines: p.lines, bytes: p.bytes, attempts: p.attempts };
}

function jobLogAttemptView(a: JobLogAttempt) {
  return { attempt: a.attempt, jobAttempt: a.jobAttempt, startedAt: iso(a.startedAt), lines: a.lines, levels: a.levels, bytes: a.bytes, dropped: a.dropped, prunedAt: iso(a.prunedAt) };
}

/**
 * A job's log summary. `lines`, `levels` and `bytes` are what is kept (not pruned); `pruned` is
 * what retention removed (null if nothing); `dropped` counts every attempt's. Each attempt shows
 * what it wrote, and when it was pruned. The bytes used against each cap: the latest attempt's
 * (each attempt has its own cap; 0 once pruned), the job's kept bytes, the tenant's usage. The
 * caps are those the tenant's lines are held to (its own where set, the server's otherwise).
 */
export function jobLogSummaryView(job: Job, s: JobLogSummary, caps: JobLogCaps) {
  const kept = s.attempts.filter((a) => a.prunedAt === null);
  const sum = (rows: JobLogAttempt[], f: (a: JobLogAttempt) => number) => rows.reduce((n, a) => n + f(a), 0);
  const bytes = sum(kept, (a) => a.bytes);
  const latest = s.attempts.at(-1);
  return {
    jobId: job.id,
    jobState: job.state,
    lines: sum(kept, (a) => a.lines),
    levels: { debug: sum(kept, (a) => a.levels.debug), info: sum(kept, (a) => a.levels.info), warn: sum(kept, (a) => a.levels.warn), error: sum(kept, (a) => a.levels.error) },
    dropped: sum(s.attempts, (a) => a.dropped),
    bytes,
    pruned: jobLogPrunedView(prunedOf(s.attempts)),
    firstAt: iso(s.firstAt),
    lastAt: iso(s.lastAt),
    attempts: s.attempts.map(jobLogAttemptView),
    caps: {
      line: { limitBytes: caps.maxLineBytes },
      attempt: { limitBytes: caps.maxAttemptBytes, usedBytes: latest && latest.prunedAt === null ? latest.bytes : 0 },
      job: { limitBytes: caps.maxJobBytes, usedBytes: bytes },
      tenant: { limitBytes: caps.maxTenantBytes, usedBytes: s.tenantBytes },
    },
  };
}

/** A job at the other end of a dependency edge. */
export function linkedJobView(l: LinkedJob) {
  return { onFailure: l.onFailure, job: jobView(l.job) };
}

export function flowView(f: Flow) {
  const outcome = f.outcome && {
    event: f.outcome.event,
    reason: f.outcome.reason,
    jobId: f.outcome.jobId,
    at: iso(f.outcome.at),
    dispatchedAt: iso(f.outcome.dispatchedAt),
  };
  return { id: f.id, status: f.status, outcome, counts: f.counts, jobs: f.jobs.map(jobView), edges: f.edges };
}

// Rows carry their tenantId. A tenant route only ever shows the token's own tenant's rows, so the
// views that copy a whole row leave it out.

export function scheduleView(schedule: Schedule) {
  const { tenantId: _tenant, ...s } = schedule;
  return {
    ...s,
    nextRunAt: iso(s.nextRunAt),
    lastRunAt: iso(s.lastRunAt),
    createdAt: iso(s.createdAt),
    updatedAt: iso(s.updatedAt),
  };
}

/**
 * A delivery as the API shows it: a dead delivery (out of attempts) as "failed", as before the
 * event log; with the event's stable id and its position in the log.
 */
export function deliveryView(d: WebhookDelivery) {
  return {
    id: d.id,
    webhookId: d.webhookId,
    event: d.event,
    eventId: d.eventUid,
    position: d.seq,
    body: d.body,
    status: d.status === "dead" ? "failed" : d.status,
    attempts: d.attempts,
    lastStatusCode: d.lastStatusCode,
    lastError: d.lastError,
    nextAttemptAt: d.nextAttemptAt,
    createdAt: d.createdAt,
    updatedAt: d.updatedAt,
  };
}

/** The secret is only returned when the webhook is created or its secret rotated; the previous secret never. */
export function webhookView(w: Webhook, includeSecret = false) {
  const { secret, previousSecret: _previous, previousSecretExpiresAt, tenantId: _tenant, ...rest } = w;
  return {
    ...rest,
    createdAt: iso(w.createdAt),
    // When the previous secret stops signing (null: there is none).
    previousSecretExpiresAt: iso(previousSecretExpiresAt ?? null),
    ...(includeSecret ? { secret } : {}),
  };
}

export function tokenView(t: ApiToken) {
  const { hash: _hash, tenantId: _tenant, ...rest } = t;
  return {
    ...rest,
    createdAt: iso(t.createdAt),
    lastUsedAt: iso(t.lastUsedAt),
    revokedAt: iso(t.revokedAt),
    expiresAt: iso(t.expiresAt ?? null),
    replacedBy: t.replacedBy ?? null,
  };
}

export function tenantView(t: Tenant) {
  return { id: t.id, name: t.name, status: t.status, quotas: t.quotas, jobLogCaps: t.jobLogCaps, createdAt: iso(t.createdAt), updatedAt: iso(t.updatedAt) };
}

/** An audit entry: ids only (token id, never a secret; no bodies). */
export function auditView(e: AuditEntry) {
  return { id: e.id, tenantId: e.tenantId, actor: e.actor, action: e.action, targetId: e.targetId, at: iso(e.at), requestId: e.requestId };
}
