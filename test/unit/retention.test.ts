// The retention decisions both stores share (src/storage/shared.ts, docs/retention.md).
import { describe, expect, it } from "vitest";
import { noRetention, retentionBound, retentionLimits } from "../../src/storage/shared.js";

const DEFAULTS = { completedMaxAgeMs: 100, cancelledMaxAgeMs: 200, deadMaxAgeMs: 0 };

describe("retentionLimits", () => {
  it("a queue's own limit, else the default; dead jobs are kept by default", () => {
    expect(retentionLimits("completed", noRetention(), DEFAULTS)).toEqual({ maxAgeMs: 100, maxCount: null });
    expect(retentionLimits("dead", noRetention(), DEFAULTS)).toEqual({ maxAgeMs: 0, maxCount: null });
    const own = { ...noRetention(), cancelledMaxAgeMs: 0, deadMaxAgeMs: 5, deadMaxCount: 3 };
    expect(retentionLimits("cancelled", own, DEFAULTS)).toEqual({ maxAgeMs: 0, maxCount: null });
    expect(retentionLimits("dead", own, DEFAULTS)).toEqual({ maxAgeMs: 5, maxCount: 3 });
  });
});

describe("retentionBound", () => {
  const nth = { finishedAt: 950, id: "j5" };
  it("nothing without a limit; the age bound is below every id at its time", () => {
    expect(retentionBound(1000, { maxAgeMs: 0, maxCount: null }, undefined)).toBeUndefined();
    expect(retentionBound(1000, { maxAgeMs: 0, maxCount: 3 }, undefined)).toBeUndefined(); // no more than 3
    expect(retentionBound(1000, { maxAgeMs: 100, maxCount: null }, nth)).toEqual({ finishedAt: 900, id: "" });
  });
  it("the later of the age and the count bound", () => {
    expect(retentionBound(1000, { maxAgeMs: 0, maxCount: 3 }, nth)).toEqual(nth);
    expect(retentionBound(1000, { maxAgeMs: 100, maxCount: 3 }, nth)).toEqual(nth);
    expect(retentionBound(1000, { maxAgeMs: 10, maxCount: 3 }, nth)).toEqual({ finishedAt: 990, id: "" });
    // The same time: the count bound, which also takes the jobs of that time with lower ids.
    expect(retentionBound(1000, { maxAgeMs: 50, maxCount: 3 }, nth)).toEqual(nth);
  });
});
