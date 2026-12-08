// A tenant's fairness settings exported and imported (src/core/queue-settings-transfer.ts,
// docs/fairness.md "Moving settings"): configuration only, checked with the API's rules, all or
// nothing, one audited queue.update per queue, and within the importing tenant only. On SQLite,
// PGlite and (with CONVEYOR_TEST_DATABASE_URL) a real PostgreSQL server.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { Broker } from "../../src/broker/broker.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ValidationError } from "../../src/core/errors.js";
import { FAIRNESS_SETTINGS, type QueueSettingsExport } from "../../src/core/queue-settings-transfer.js";
import { tenantId } from "../../src/core/tenant.js";
import type { Store } from "../../src/storage/store.js";
import { TABLES } from "../../src/storage/transfer.js";
import { ManualClock } from "../../src/util/clock.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { T } from "./store-contract.js";

const ACME = tenantId("acme");
const BRAVO = tenantId("bravo");
const MINUTE = 60_000;

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

for (const spec of specs) {
  describe(`queue settings export and import: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let acme: Conveyor;
    let bravo: Conveyor;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      store = h.store;
      await store.migrate();
      for (const id of [ACME, BRAVO]) await store.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
      const base = new Conveyor({ store, clock: new ManualClock(T) });
      [acme, bravo] = [await base.forTenant(ACME), await base.forTenant(BRAVO)];
    });
    afterEach(async () => {
      await h.cleanup();
    });

    /** acme: a rate-limited, grouped queue with aging, used (buckets, turns, running jobs), and a plain one. */
    async function configureAcme() {
      await acme.updateQueue("emails", { rateLimitMax: 10, rateLimitIntervalMs: 1000, groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: MINUTE, agingMs: 10 * MINUTE });
      await acme.updateQueue("reports", { concurrency: 3 });
      await acme.enqueueBulk(["a", "a", "b"].map((group) => ({ queue: "emails", name: "x", group })));
      const broker = new Broker(acme);
      for (let i = 0; i < 3; i++) await broker.claim(["emails"], "w");
    }
    const audits = async (c: Conveyor) => (await c.store.listAudit({ limit: 100 })).items;

    it("exports configuration only: each queue's fairness settings (0: unset), no buckets, turns or running counts", async () => {
      await configureAcme();
      const doc = await acme.exportQueueSettings();
      expect(doc).toEqual({
        format: "conveyor-queue-settings",
        version: 1,
        tenant: ACME,
        exportedAt: new Date(T).toISOString(),
        queues: [
          { name: "emails", rateLimitMax: 10, rateLimitIntervalMs: 1000, groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: MINUTE, agingMs: 10 * MINUTE },
          { name: "reports", rateLimitMax: 0, rateLimitIntervalMs: 0, groupConcurrency: 0, groupRateLimitMax: 0, groupRateLimitIntervalMs: 0, agingMs: 0 },
        ],
      });
      // (The whole-database export leaves the runtime tables out too.)
      expect(TABLES.map((t) => t.name).filter((n) => ["job_groups", "rate_limit_buckets"].includes(n))).toEqual([]);
    });

    it("imports into another tenant: writes every queue in one go, one queue.update audit entry each with old and new values, says what it overwrote; the source is untouched", async () => {
      await configureAcme();
      const doc = await acme.exportQueueSettings();
      await bravo.updateQueue("emails", { rateLimitMax: 99, rateLimitIntervalMs: 1000, agingMs: MINUTE });
      const before = (await audits(bravo)).length;
      const result = await bravo.importQueueSettings(doc);
      expect(result).toEqual({
        tenant: BRAVO,
        queues: [
          {
            name: "emails",
            created: false,
            changes: {
              rateLimitMax: { from: 99, to: 10 },
              groupConcurrency: { from: null, to: 2 },
              groupRateLimitMax: { from: null, to: 5 },
              groupRateLimitIntervalMs: { from: null, to: MINUTE },
              agingMs: { from: MINUTE, to: 10 * MINUTE },
            },
            overwrote: ["rateLimitMax", "agingMs"],
          },
          { name: "reports", created: true, changes: {}, overwrote: [] },
        ],
      });
      expect(await bravo.queueSettings("emails")).toMatchObject({ rateLimitMax: 10, rateLimitIntervalMs: 1000, groupConcurrency: 2, agingMs: 10 * MINUTE });
      const all = await audits(bravo);
      const entries = all.slice(0, all.length - before).reverse();
      expect(entries.map((e) => [e.action, e.targetId, e.changes])).toEqual([
        ["queue.update", "emails", { rateLimitMax: { from: 99, to: 10 }, groupConcurrency: { from: null, to: 2 }, groupRateLimitMax: { from: null, to: 5 }, groupRateLimitIntervalMs: { from: null, to: MINUTE }, agingMs: { from: MINUTE, to: 10 * MINUTE } }],
        ["queue.update", "reports", undefined],
      ]);
      // acme, the source, kept its settings; its audit log has no import entries.
      expect((await acme.exportQueueSettings()).queues).toEqual(doc.queues);
      expect((await audits(acme)).every((e) => e.at === T && ["emails", "reports"].includes(e.targetId))).toBe(true);
      expect(await audits(acme)).toHaveLength(2);
    });

    it("round trip: importing an export into an empty tenant gives the same settings back", async () => {
      await configureAcme();
      const doc = await acme.exportQueueSettings();
      await bravo.importQueueSettings(doc);
      expect({ ...(await bravo.exportQueueSettings()), tenant: ACME }).toEqual(doc);
    });

    it.each<[string, (doc: QueueSettingsExport) => unknown, string]>([
      ["an unknown field in a queue", (d) => ({ ...d, queues: [d.queues[0], { ...d.queues[1], burstMs: 5 }] }), 'queues[1] (reports): unknown field "burstMs"'],
      ["an unknown top-level field", (d) => ({ ...d, owner: "me" }), 'unknown field "owner"'],
      ["a negative value", (d) => ({ ...d, queues: [d.queues[0], { ...d.queues[1], agingMs: -1 }] }), "queues[1] (reports): agingMs must be a non-negative integer, got -1"],
      ["a fraction", (d) => ({ ...d, queues: [{ ...d.queues[0], groupConcurrency: 1.5 }] }), "queues[0] (emails): groupConcurrency must be a non-negative integer, got 1.5"],
      ["a string", (d) => ({ ...d, queues: [{ ...d.queues[0], rateLimitMax: "10" }] }), 'queues[0] (emails): rateLimitMax must be a non-negative integer, got "10"'],
      ["a bad queue name", (d) => ({ ...d, queues: [{ ...d.queues[0], name: "no spaces" }] }), "queues[0].name must be a queue name"],
      ["a queue listed twice", (d) => ({ ...d, queues: [d.queues[0], d.queues[0]] }), "queues[1] (emails): queue emails is listed twice"],
      ["another format", (d) => ({ ...d, format: "conveyor-export" }), "not a queue settings export"],
      ["another version", (d) => ({ ...d, version: 2 }), "settings file version 2 is not supported"],
      ["a tenant that is not a string", (d) => ({ ...d, tenant: 7 }), "tenant must be a string, got 7"],
      ["an exportedAt that is not a string", (d) => ({ ...d, exportedAt: { at: 1 } }), 'exportedAt must be a string, got {"at":1}'],
      ["a rate limit without its interval", (d) => ({ ...d, queues: [{ name: "fresh", groupRateLimitMax: 5 }] }), "groupRateLimitIntervalMs is required when groupRateLimitMax is set"],
    ])("refuses %s with a clear message, and changes nothing", async (_what, damage, message) => {
      await configureAcme();
      const doc = await acme.exportQueueSettings();
      await bravo.updateQueue("emails", { rateLimitMax: 99, rateLimitIntervalMs: 1000 });
      const [settings, log] = [await bravo.exportQueueSettings(), await audits(bravo)];
      await expect(bravo.importQueueSettings(damage(doc))).rejects.toThrow(ValidationError);
      await expect(bravo.importQueueSettings(damage(doc))).rejects.toThrow(message);
      expect(await bravo.exportQueueSettings()).toEqual(settings);
      expect(await audits(bravo)).toEqual(log);
    });

    it("is all or nothing: a queue refused against its current settings leaves the queues before it unchanged too", async () => {
      // The file is fine on its own, but bravo's "late" has no group rate interval: refused in the
      // transaction, after "early" (first in the file and in lock order) was written, then rolled back.
      const doc = { format: "conveyor-queue-settings", version: 1, tenant: ACME, exportedAt: "", queues: [{ name: "early", agingMs: MINUTE }, { name: "late", groupRateLimitMax: 5 }] };
      await expect(bravo.importQueueSettings(doc)).rejects.toThrow("groupRateLimitIntervalMs is required when groupRateLimitMax is set");
      expect((await bravo.exportQueueSettings()).queues).toEqual([]);
      expect(await audits(bravo)).toEqual([]);
    });

    it("every exported setting is one the API takes", () => {
      expect([...FAIRNESS_SETTINGS].sort()).toEqual(["agingMs", "groupConcurrency", "groupRateLimitIntervalMs", "groupRateLimitMax", "rateLimitIntervalMs", "rateLimitMax"]);
    });
  });
}
