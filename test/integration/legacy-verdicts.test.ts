// Flow verdicts recorded before the event log, that no dispatcher had delivered yet: migration 10
// copies them into the log (and marks them dispatched), and they are delivered from there, to the
// webhooks that existed before the upgrade. On SQLite and on PostgreSQL (PGlite).
import type { PGlite } from "@electric-sql/pglite";
import { DatabaseSync } from "node:sqlite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Conveyor } from "../../src/core/conveyor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { checksumOf } from "../../src/storage/migrate.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import { PG_MIGRATIONS, PG_SCHEMA_MIGRATIONS, withSchema } from "../../src/storage/postgres/migrations.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { SCHEMA_VERSION, type Store } from "../../src/storage/store.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

/** What a version-9 database holds: a webhook, a delivered verdict and an undelivered one. */
const V9_ROWS = (q: (name: string) => string, bool: (b: boolean) => string) => `
  INSERT INTO ${q("webhooks")} (id, url, secret, events, queues, enabled, created_at)
    VALUES ('hook-1', 'https://example.test/hook', 's', '["flow.completed","flow.failed"]', '[]', ${bool(true)}, ${T - 10_000});
  INSERT INTO ${q("flow_events")} (flow_id, event, reason, job_id, at, dispatched_at) VALUES ('sent', 'flow.completed', NULL, NULL, ${T - 5000}, ${T - 4000});
  INSERT INTO ${q("flow_events")} (flow_id, event, reason, job_id, at, dispatched_at) VALUES ('waiting', 'flow.failed', 'dead', 'job-1', ${T - 3000}, NULL);
`;

async function expectDeliveredFromTheLog(store: Store): Promise<void> {
  await store.sequenceEvents(100);
  const events = await store.listEvents();
  expect(events.map((e) => ({ position: e.position, type: e.type, flowId: e.flowId, jobId: e.jobId, orderKey: e.orderKey, data: e.data, at: e.at }))).toEqual([
    {
      position: 1,
      type: "flow.failed",
      flowId: "waiting",
      jobId: "job-1",
      orderKey: "flow:waiting",
      data: { tenantId: DEFAULT_TENANT, flowId: "waiting", event: "flow.failed", reason: "dead", jobId: "job-1", at: T - 3000 },
      at: T - 3000,
    },
  ]);
  expect(await store.lastEventPosition()).toBe(1);
  // Marked dispatched: the old way of delivering verdicts has nothing left.
  expect((await store.forTenant(DEFAULT_TENANT).getFlowOutcome("waiting"))!.dispatchedAt).toBe(T - 3000);
  expect((await store.forTenant(DEFAULT_TENANT).getFlowOutcome("sent"))!.dispatchedAt).toBe(T - 4000);
  const sent: string[] = [];
  const d = new WebhookDispatcher(new Conveyor({ store }), async (_url, init) => (sent.push(JSON.parse(String(init.body)).data.id), new Response("ok")));
  await d.fanOut(); // the webhook predates the log: its cursor starts at the oldest event
  await d.deliverDue();
  expect(sent).toEqual(["waiting"]);
}

describe("flow verdicts not yet delivered when the event log was added", () => {
  it("SQLite: the event log migration puts them in the log, and they are delivered from it", async () => {
    const tmp = tempDir();
    try {
      const file = tmp.file();
      const old = new DatabaseSync(file);
      for (const sql of MIGRATIONS.slice(0, 9)) old.exec(sql);
      old.exec("PRAGMA user_version = 9");
      old.exec(V9_ROWS((n) => n, (b) => (b ? "1" : "0")));
      old.close();
      const store = new SqliteStore(file);
      try {
        expect(await store.migrate()).toBe(SCHEMA_VERSION);
        await expectDeliveredFromTheLog(store);
      } finally {
        await store.close();
      }
    } finally {
      tmp.cleanup();
    }
  });

  describe("PostgreSQL (PGlite)", () => {
    let pg: PGlite;
    beforeAll(async () => {
      pg = await createPGlite();
    }, 120_000);
    afterAll(async () => {
      await pg.close();
    });

    it("the event log migration puts them in the log (the sequencer numbers them), and they are delivered from it", async () => {
      const q = '"legacy"';
      const baseline = PG_MIGRATIONS[0]!;
      await pg.exec(`CREATE SCHEMA ${q};`);
      await pg.exec(withSchema(baseline.sql, q));
      await pg.exec(withSchema(PG_SCHEMA_MIGRATIONS, q));
      await pg.query(`INSERT INTO ${q}.schema_migrations (version, name, checksum, applied_at) VALUES (9, 'baseline', $1, 0)`, [checksumOf(baseline.sql)]);
      await pg.exec(V9_ROWS((n) => `${q}.${n}`, (b) => String(b)));
      const store = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: "legacy" });
      expect(await store.migrate()).toBe(SCHEMA_VERSION);
      await expectDeliveredFromTheLog(store);
    });
  });
});
