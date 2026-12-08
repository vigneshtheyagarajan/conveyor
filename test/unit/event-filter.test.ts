// eventBatchId: the batch a stored event is about, read defensively from its stored data.
import { describe, expect, it } from "vitest";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { eventBatchId } from "../../src/events/filter.js";
import type { StoredEvent } from "../../src/storage/store.js";

const event = (type: string, data: unknown): StoredEvent => ({
  tenantId: DEFAULT_TENANT,
  id: 1,
  position: 1,
  uid: "u",
  type,
  jobId: null,
  queue: null,
  flowId: null,
  orderKey: "k",
  data: data as never,
  traceparent: null,
  at: 0,
});

describe("eventBatchId", () => {
  it("a batch event's own batchId; a job event's job's batchId", () => {
    for (const type of ["batch.completed", "batch.failed", "batch.cancelled", "batch.retried"]) expect(eventBatchId(event(type, { batchId: "b1" }))).toBe("b1");
    expect(eventBatchId(event("job.completed", { job: { batchId: "b2" } }))).toBe("b2");
  });

  it("null for an event about no batch, and for stored data that doesn't name one as a string", () => {
    expect(eventBatchId(event("job.completed", { job: { batchId: null } }))).toBeNull();
    expect(eventBatchId(event("flow.completed", { id: "f" }))).toBeNull();
    expect(eventBatchId(event("batch.completed", { batchId: 7 }))).toBeNull();
    expect(eventBatchId(event("batch.completed", null))).toBeNull();
    expect(eventBatchId(event("job.enqueued", null))).toBeNull();
  });
});
