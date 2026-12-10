import type { ApiToken, AuditEntry, BreakerView, Flow, Job, LinkedJob, QueueSettings, Schedule, Webhook, WebhookDelivery } from "../core/types.js";
import type { Tenant } from "../core/tenant.js";
import type { Conveyor } from "../core/conveyor.js";

const iso = (ms: number | null) => (ms == null ? null : new Date(ms).toISOString());

/**
 * A queue's settings (and stats) as the API and the CLI show them, with its circuit breaker (null
 * if it has none): its settings and its state as it is now (Conveyor.breaker).
 */
export function queueView<T extends QueueSettings>(q: T, breaker: BreakerView | null): Omit<T, "breaker"> & { breaker: BreakerView | null } {
  return { ...q, breaker };
}

/** A queue's settings (or stats) with its breaker as it is now (read only for a queue that has one). */
export async function withBreaker<T extends QueueSettings>(conveyor: Pick<Conveyor, "breaker">, q: T) {
  return queueView(q, q.breaker ? await conveyor.breaker(q.name, q.breaker) : null);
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
  return { id: t.id, name: t.name, status: t.status, quotas: t.quotas, createdAt: iso(t.createdAt), updatedAt: iso(t.updatedAt) };
}

/** An audit entry: ids only (token id, never a secret; no bodies). */
export function auditView(e: AuditEntry) {
  return { id: e.id, tenantId: e.tenantId, actor: e.actor, action: e.action, targetId: e.targetId, at: iso(e.at), requestId: e.requestId };
}
