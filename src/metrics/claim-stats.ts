// The claim counts (conveyor_claims_throttled_total, conveyor_claims_group_skipped_total) into the
// database, so that every serve shows every process's claims, workers' included (docs/fairness.md).
//
// A claim only counts in memory (SystemStore.claimStats): writing a row for each claim would put a
// write on every claim, and a throttled poll writes nothing at all. The flusher adds what was
// counted since the last flush to metric_samples, in one transaction, every `intervalMs` (10 s by
// default), and only when there is something to add. Every serve renders the stored samples like
// the folded metrics. What a process counted since its last flush is lost if it dies (stop()
// flushes); a write that fails puts its counts back, to be added by the next flush.
import type { Logger } from "../core/logger.js";
import type { ClaimStats, SystemStore } from "../storage/store.js";
import type { TenantId } from "../core/tenant.js";
import { METRICS, type MetricSample } from "./fold.js";

export const CLAIM_STATS_FLUSH_MS = 10_000;

const sample = (tenantId: TenantId, name: string, labels: string, value: number): MetricSample => ({ tenantId, name, queue: "", labels, le: "", value });

/** Take the counts out of `stats` (which starts again from 0) as metric samples. */
export function drainClaimStats(stats: ClaimStats): MetricSample[] {
  const out: MetricSample[] = [];
  for (const [tenant, c] of stats) {
    if (c.throttled > 0) out.push(sample(tenant, METRICS.claimsThrottled.name, "", c.throttled));
    for (const reason of ["concurrency", "rate"] as const) {
      if (c.groupSkipped[reason] > 0) out.push(sample(tenant, METRICS.claimsGroupSkipped.name, `reason="${reason}"`, c.groupSkipped[reason]));
    }
  }
  stats.clear();
  return out;
}

/** Put samples taken by drainClaimStats back (their write failed). */
export function restoreClaimStats(stats: ClaimStats, samples: MetricSample[]): void {
  for (const s of samples) {
    let c = stats.get(s.tenantId);
    if (!c) stats.set(s.tenantId, (c = { throttled: 0, groupSkipped: { concurrency: 0, rate: 0 } }));
    if (s.name === METRICS.claimsThrottled.name) c.throttled += s.value;
    else c.groupSkipped[s.labels === 'reason="rate"' ? "rate" : "concurrency"] += s.value;
  }
}

/** Add this process's claim counts to the database now; the number of samples written. */
export async function flushClaimStats(system: SystemStore): Promise<number> {
  const samples = drainClaimStats(system.claimStats);
  if (samples.length === 0) return 0;
  try {
    await system.addMetricSamples(samples);
  } catch (err) {
    restoreClaimStats(system.claimStats, samples);
    throw err;
  }
  return samples.length;
}

/** Flushes a store's claim counts every `intervalMs` while started, and once more on stop(). */
export class ClaimStatsFlusher {
  private timer?: NodeJS.Timeout;
  private flushing?: Promise<unknown>;

  constructor(
    private readonly system: SystemStore,
    private readonly logger?: Logger,
    private readonly intervalMs = CLAIM_STATS_FLUSH_MS,
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => void this.flush(), this.intervalMs);
    this.timer.unref?.();
  }

  /** One flush now (none while one is running); errors are logged, and the counts kept for the next. */
  async flush(): Promise<void> {
    if (this.flushing) return;
    this.flushing = flushClaimStats(this.system)
      .catch((err) => this.logger?.warn("could not write the claim counts; they will be written with the next", { err }))
      .finally(() => (this.flushing = undefined));
    await this.flushing;
  }

  async stop(): Promise<void> {
    clearInterval(this.timer);
    this.timer = undefined;
    await this.flushing;
    await this.flush();
  }
}
