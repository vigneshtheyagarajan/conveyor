// The claim counts' way into the database (src/metrics/claim-stats.ts): taken from memory as
// samples, put back if their write fails, and nothing written when there is nothing to add.
import { describe, expect, it } from "vitest";
import { ClaimStatsFlusher, drainClaimStats, flushClaimStats } from "../../src/metrics/claim-stats.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import type { MetricSample } from "../../src/metrics/fold.js";
import type { ClaimStats, SystemStore } from "../../src/storage/store.js";

const ACME = tenantId("acme");

function fakeSystem(fail = 0) {
  const claimStats: ClaimStats = new Map();
  const written: MetricSample[][] = [];
  let failures = fail;
  const system = {
    claimStats,
    async addMetricSamples(samples: MetricSample[]) {
      if (failures-- > 0) throw new Error("database is locked");
      written.push(samples);
    },
  } as unknown as SystemStore;
  return { system, claimStats, written };
}

describe("claim counts into the database", () => {
  it("become one sample per tenant and metric (reason as the only label), and start again from 0", () => {
    const stats: ClaimStats = new Map([
      [DEFAULT_TENANT, { throttled: 2, groupSkipped: { concurrency: 1, rate: 0 } }],
      [ACME, { throttled: 0, groupSkipped: { concurrency: 0, rate: 3 } }],
    ]);
    expect(drainClaimStats(stats).map((s) => [s.tenantId, s.name, s.queue, s.labels, s.value])).toEqual([
      [DEFAULT_TENANT, "conveyor_claims_throttled_total", "", "", 2],
      [DEFAULT_TENANT, "conveyor_claims_group_skipped_total", "", 'reason="concurrency"', 1],
      [ACME, "conveyor_claims_group_skipped_total", "", 'reason="rate"', 3],
    ]);
    expect(stats.size).toBe(0);
  });

  it("write nothing when nothing was counted", async () => {
    const { system, written } = fakeSystem();
    expect(await flushClaimStats(system)).toBe(0);
    expect(written).toEqual([]);
  });

  it("are kept for the next flush when a write fails: nothing is lost or counted twice", async () => {
    const { system, claimStats, written } = fakeSystem(1);
    claimStats.set(DEFAULT_TENANT, { throttled: 2, groupSkipped: { concurrency: 0, rate: 0 } });
    const flusher = new ClaimStatsFlusher(system);
    await flusher.flush(); // fails: logged (no logger here), counts put back
    claimStats.get(DEFAULT_TENANT)!.throttled += 1; // a claim meanwhile
    await flusher.stop(); // the last flush
    expect(written.map((w) => w.map((s) => s.value))).toEqual([[3]]);
    expect(claimStats.size).toBe(0);
  });
});
