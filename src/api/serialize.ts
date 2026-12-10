import type { ApiToken, AuditEntry, Batch, BreakerView, Flow, GroupLimit, GroupStatus, Job, LinkedJob, QueueSettings, Schedule, Webhook, WebhookDelivery, WorkerRecord } from "../core/types.js";
import type { Tenant } from "../core/tenant.js";
import type { WaitExplanation } from "../core/explain.js";
import { prunedOf, type JobLogAttempt, type JobLogCaps, type JobLogLine, type JobLogPruned, type JobLogSummary } from "../core/job-logs.js";
import type { Conveyor } from "../core/conveyor.js";

const iso = (ms: number | null) => (ms == null ? null : new Date(ms).toISOString());

/**
 * A queue's settings (and stats) as the API and the CLI show them, with its circuit breaker (null
 * if it has none): its settings and its state as it is now (Conveyor.breaker).
 */
export function queueWithBreaker<T extends QueueSettings>(q: T, breaker: BreakerView | null): Omit<ReturnType<typeof queueView<T>>, "breaker"> & { breaker: BreakerView | null } {
  return { ...queueView(q), breaker };
}

/** A queue's settings (or stats) with its breaker as it is now (read only for a queue that has one). */
export async function withBreaker<T extends QueueSettings>(conveyor: Pick<Conveyor, "breaker">, q: T) {
  return queueWithBreaker(q, q.breaker ? await conveyor.breaker(q.name, q.breaker) : null);
}

/** A queue's circuit breaker as the API and the CLI show it (GET /v1/queues/:name/breaker). */
export function breakerBody(queue: string, view: BreakerView) {
  return { queue, ...view };
}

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
    concurrencyKey: j.concurrencyKey,
    scheduleId: j.scheduleId,
    flowId: j.flowId,
    flowKey: j.flowKey,
    terminatedBy: j.terminatedBy,
    timeoutMs: j.timeoutMs,
    runAt: iso(j.runAt),
    // Only for a job that has a deadline: a job without one looks as it did before deadlines.
    ...(j.expireAfterMs !== null ? { expireAfterMs: j.expireAfterMs } : {}),
    ...(j.expiresAt !== null ? { expiresAt: iso(j.expiresAt) } : {}),
    createdAt: iso(j.createdAt),
    startedAt: iso(j.startedAt),
    finishedAt: iso(j.finishedAt),
    workerId: j.workerId,
    leaseExpiresAt: iso(j.leaseExpiresAt),
    traceparent: j.traceparent,
    // Only when the job has one, as on the job itself.
    ...(j.group !== undefined ? { group: j.group } : {}),
    // Only for a job in a batch: every other job is shown as it always was.
    ...(j.batchId !== null ? { batchId: j.batchId } : {}),
    // Only for a job that requires labels: a job without them looks as it always did.
    ...(j.requiredLabels ? { requiredLabels: j.requiredLabels } : {}),
    tags: j.tags,
  };
}

/** A worker of the registry (its tenant left out, as in every tenant route's view). */
export function workerView(w: WorkerRecord) {
  return {
    id: w.id,
    state: w.state,
    labels: w.labels,
    queues: w.queues,
    name: w.name,
    version: w.version,
    host: w.host,
    concurrency: w.concurrency,
    registeredAt: iso(w.registeredAt),
    lastHeartbeatAt: iso(w.lastHeartbeatAt),
    stateChangedAt: iso(w.stateChangedAt),
    drainDeadline: iso(w.drainDeadline),
  };
}

/**
 * A batch: its state and per-state counts (stored, never counted from its jobs), its callback
 * (queue, name and data; attempts and backoff are internal), and its times.
 */
export function batchView(b: Batch) {
  return {
    id: b.id,
    name: b.name,
    metadata: b.metadata,
    state: b.state,
    counts: b.counts,
    total: b.total,
    callback: b.callback && { queue: b.callback.queue, name: b.callback.name, data: b.callback.data },
    createdAt: iso(b.createdAt),
    updatedAt: iso(b.updatedAt),
    closedAt: iso(b.closedAt),
    finishedAt: iso(b.finishedAt),
    cancelledAt: iso(b.cancelledAt),
  };
}

/** One group of a queue (GET /v1/queues/:name/groups). */
export function groupView(g: GroupStatus) {
  return { ...g, lastServedAt: iso(g.lastServedAt) };
}

/**
 * A queue's settings (and stats) as the API shows them: defaultExpireAfterMs only when a queue has
 * a default deadline (0: none), so a queue without one looks as it did before deadlines.
 */
export function queueView<Q extends QueueSettings>(q: Q): Omit<Q, "defaultExpireAfterMs"> & { defaultExpireAfterMs?: number } {
  const { defaultExpireAfterMs, ...rest } = q;
  return (defaultExpireAfterMs ?? 0) > 0 ? { ...rest, defaultExpireAfterMs } : rest;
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

/**
 * An audit entry: ids only (token id, never a secret; no bodies), and the values a change of
 * settings changed (`detail`: a group limit's key and its limit before and after; null otherwise).
 */
export function auditView(e: AuditEntry) {
  return { id: e.id, tenantId: e.tenantId, actor: e.actor, action: e.action, targetId: e.targetId, at: iso(e.at), requestId: e.requestId, ...(e.changes ? { changes: e.changes } : {}), ...(e.details != null ? { details: e.details } : {}) };
}

/** Why a job hasn't started (core/explain.ts), with its time as ISO-8601. */
export function explanationView(e: WaitExplanation) {
  return { ...e, checkedAt: iso(e.checkedAt) };
}

/** A concurrency group's limit (its tenant is the token's: left out, like the other views). */
export function groupLimitView(l: GroupLimit) {
  return { queue: l.queue, concurrencyKey: l.concurrencyKey, limit: l.limit, createdAt: iso(l.createdAt), updatedAt: iso(l.updatedAt) };
}
