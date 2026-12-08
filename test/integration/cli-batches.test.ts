// The batch commands of the CLI (batch-create, batch-show, batch-list, batch-close, batch-cancel,
// batch-retry, and enqueue --batch): main() in-process, on a store it is given (main's `store`
// option), with the same tests on SQLite and PostgreSQL on PGlite.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { main } from "../../src/cli/index.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Store, TenantStore } from "../../src/storage/store.js";
import { pgliteSpec, sqliteFileSpec, type StoreHarness, type StoreSpec } from "../store-specs.js";

for (const spec of [sqliteFileSpec, pgliteSpec()] as StoreSpec[]) {
  describe(`batch commands: ${spec.name}`, () => {
    let h: StoreHarness;
    let store: Store;
    let view: TenantStore;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
      vi.stubEnv("CONVEYOR_DATABASE_URL", "");
      h = await spec.create();
      store = h.store;
      await store.migrate();
      view = store.forTenant(DEFAULT_TENANT);
    });
    afterEach(async () => {
      vi.unstubAllEnvs();
      await h.cleanup();
    });

    /** Run the CLI on the test's store. */
    async function cli(...args: string[]) {
      const out: string[] = [];
      const err: string[] = [];
      const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
      const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
      try {
        const code = await main(args, { store });
        return { code, stdout: out.join(""), stderr: err.join("") };
      } finally {
        o.mockRestore();
        e.mockRestore();
      }
    }
    const json = async (...args: string[]) => {
      const res = await cli(...args, "--json");
      expect(res, res.stderr).toMatchObject({ code: 0 });
      return JSON.parse(res.stdout);
    };

    it("batch-create: an open batch, with a name, metadata and a callback; bad JSON or half a callback is a usage error", async () => {
      const res = await cli("batch-create", "--name", "import", "--metadata", '{"file":"a.csv"}', "--callback-queue", "after", "--callback-name", "notify", "--callback-data", '{"to":"ops"}');
      expect(res.code).toBe(0);
      const [id] = /^batch (\S+) \(open\)\n$/.exec(res.stdout)!.slice(1);
      expect(await view.getBatch(id!)).toMatchObject({ name: "import", metadata: { file: "a.csv" }, state: "open", callback: { queue: "after", name: "notify", data: { to: "ops" } } });
      expect(await json("batch-create")).toMatchObject({ name: "", state: "open", total: 0 });
      expect(await cli("batch-create", "--metadata", "{nope")).toMatchObject({ code: 1, stderr: expect.stringContaining("error: --metadata must be JSON") });
      expect(await cli("batch-create", "--callback-queue", "after")).toMatchObject({ code: 1, stderr: "error: --callback-queue and --callback-name go together\nrun `conveyor --help` for usage\n" });
      expect((await view.listBatches({})).items).toHaveLength(2);
    });

    it("enqueue --batch: the job joins an open batch; a closed batch or a missing one is a clear error, and nothing is added", async () => {
      const { id } = await json("batch-create", "--name", "b");
      const res = await cli("enqueue", "q", "x", "--batch", id);
      expect(res.code).toBe(0);
      expect(res.stdout).toMatch(new RegExp(`^enqueued \\S+ \\(waiting\\) in batch ${id}\\n$`));
      await cli("batch-close", id);
      expect(await cli("enqueue", "q", "x", "--batch", id)).toMatchObject({ code: 1, stderr: `error: batch ${id} is closed (running): jobs can only be added while it is open\n` });
      expect(await cli("enqueue", "q", "x", "--batch", "no-such-batch")).toMatchObject({ code: 1, stderr: "error: batch no-such-batch not found\n" });
      expect((await view.getBatch(id))!.total).toBe(1);
      expect((await view.listJobs({})).items).toHaveLength(1);
    });

    it("batch-show: its state, name and counts by state; a missing batch is a clear error", async () => {
      const { id } = await json("batch-create", "--name", "import");
      await cli("enqueue", "q", "x", "--batch", id);
      await cli("enqueue", "q", "x", "--batch", id, "--delay", "60000");
      const res = await cli("batch-show", id);
      expect(res).toMatchObject({ code: 0, stdout: `batch ${id} "import" (open), 2 jobs\nSTATE    JOBS\ndelayed  1\nwaiting  1\n` });
      expect(await json("batch-show", id)).toMatchObject({ id, counts: { waiting: 1, delayed: 1 }, total: 2 });
      expect(await cli("batch-show", "no-such-batch")).toMatchObject({ code: 1, stderr: "error: batch no-such-batch not found\n" });
    });

    it("batch-list: newest first, as a table; --state filters, and an unknown state is a usage error", async () => {
      const a = await json("batch-create", "--name", "first");
      const b = await json("batch-create", "--name", "second");
      await cli("batch-close", a.id);
      const res = await cli("batch-list");
      expect(res.code).toBe(0);
      const lines = res.stdout.trim().split("\n");
      expect(lines[0]).toMatch(/^ID\s+NAME\s+STATE\s+TOTAL\s+CREATEDAT\s+FINISHEDAT$/);
      expect(lines.slice(1).map((l) => l.split(/\s+/).slice(0, 3))).toEqual([
        [b.id, "second", "open"],
        [a.id, "first", "completed"],
      ]);
      expect((await json("batch-list", "--state", "open")).items.map((x: { id: string }) => x.id)).toEqual([b.id]);
      expect(await cli("batch-list", "--state", "done")).toMatchObject({ code: 1, stderr: expect.stringContaining('error: --state must be one of open, running, completed, failed, cancelled; got "done"') });
    });

    it("batch-close: closes it (an empty one completes at once); closing again or a missing batch is a clear error", async () => {
      const { id } = await json("batch-create");
      await cli("enqueue", "q", "x", "--batch", id);
      expect(await cli("batch-close", id)).toMatchObject({ code: 0, stdout: `closed batch ${id} (running)\n` });
      expect(await cli("batch-close", id)).toMatchObject({ code: 1, stderr: `error: batch ${id} is already closed (running)\n` });
      expect(await cli("batch-close", "no-such-batch")).toMatchObject({ code: 1, stderr: "error: batch no-such-batch not found\n" });
      const empty = await json("batch-create");
      expect(await cli("batch-close", empty.id)).toMatchObject({ code: 0, stdout: `closed batch ${empty.id} (completed)\n` });
    });

    it("batch-cancel: every unfinished job cancelled at once, with the CLI in the audit log; a finished batch is a clear error", async () => {
      const { id } = await json("batch-create");
      await cli("enqueue", "q", "x", "--batch", id);
      await cli("enqueue", "q", "x", "--batch", id);
      expect(await cli("batch-cancel", id)).toMatchObject({ code: 0, stdout: `cancelled batch ${id}: 2 jobs cancelled\n` });
      expect(await view.getBatch(id)).toMatchObject({ state: "cancelled", counts: { cancelled: 2 } });
      expect((await view.listAudit({})).items.map((a) => [a.action, a.targetId, a.actor.kind])).toEqual([
        ["batch.cancel", id, "cli"],
        ["batch.create", id, "cli"],
      ]);
      expect(await cli("batch-cancel", id)).toMatchObject({ code: 1, stderr: `error: batch ${id} has already finished (cancelled): nothing to cancel\n` });
      expect(await cli("batch-cancel", "no-such-batch")).toMatchObject({ code: 1, stderr: "error: batch no-such-batch not found\n" });
    });

    it("batch-retry: every dead or cancelled job back at once, the batch running again; nothing to retry is a clear error", async () => {
      const { id } = await json("batch-create");
      await cli("enqueue", "q", "x", "--batch", id);
      expect(await cli("batch-retry", id)).toMatchObject({ code: 1, stderr: `error: batch ${id} has no dead or cancelled job to retry\n` });
      await cli("batch-cancel", id);
      expect(await cli("batch-retry", id)).toMatchObject({ code: 0, stdout: `retried batch ${id} (running)\n` });
      expect(await view.getBatch(id)).toMatchObject({ state: "running", counts: { waiting: 1, cancelled: 0 } });
      expect((await view.listAudit({})).items.map((a) => a.action)).toEqual(["batch.retry", "batch.cancel", "batch.create"]);
    });

    it("quotas: batch-create over maxOpenBatches and enqueue --batch over maxJobsPerBatch are clear errors that add nothing; tenants quota sets them, tenants usage shows them", async () => {
      expect(await cli("tenants", "quota", "default", "--max-open-batches", "1", "--max-jobs-per-batch", "1")).toMatchObject({ code: 0 });
      const { id } = await json("batch-create");
      expect(await cli("batch-create")).toMatchObject({ code: 1, stderr: "error: quota maxOpenBatches (1) reached\n" });
      expect((await cli("enqueue", "q", "x", "--batch", id)).code).toBe(0);
      expect(await cli("enqueue", "q", "x", "--batch", id)).toMatchObject({ code: 1, stderr: "error: quota maxJobsPerBatch (1) reached\n" });
      expect((await view.listBatches({})).items).toHaveLength(1);
      expect((await view.getBatch(id))!.total).toBe(1);
      const usage = await cli("tenants", "usage", "default");
      expect(usage.stdout).toMatch(/^open batches\s+1\s+1$/m);
      expect(usage.stdout).toMatch(/^jobs in the largest open batch\s+1\s+1$/m);
      // Cleared: the deployment's default applies, shown as such; "unlimited" isn't one of these quotas' values.
      expect(await cli("tenants", "quota", "default", "--max-open-batches", "default")).toMatchObject({ code: 0 });
      expect((await cli("tenants", "usage", "default")).stdout).toMatch(/^open batches\s+1\s+1000 \(default\)$/m);
      expect(await cli("tenants", "quota", "default", "--max-jobs-per-batch", "unlimited")).toMatchObject({
        code: 1,
        stderr: expect.stringContaining("error: --max-jobs-per-batch takes a number, or default (the deployment's: CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH)"),
      });
    });

    it("a job outside a batch prints as it always did (no batchId); a batch job shows its batchId", async () => {
      const plain = await json("enqueue", "q", "x");
      expect(plain).not.toHaveProperty("batchId");
      expect((await cli("job", plain.id)).stdout).not.toContain("batchId");
      const { id } = await json("batch-create");
      expect(await json("enqueue", "q", "x", "--batch", id)).toMatchObject({ batchId: id });
    });

    it("the other forms: a callback without data, --callback-data alone refused, an unnamed batch of one job, --json for close, cancel and retry, and a deployment default of 0 shown as unlimited", async () => {
      const withCallback = await json("batch-create", "--callback-queue", "after", "--callback-name", "notify");
      expect(await view.getBatch(withCallback.id)).toMatchObject({ callback: { queue: "after", name: "notify" } });
      expect((await view.getBatch(withCallback.id))!.callback!.data).toEqual({});
      expect(await cli("batch-create", "--callback-data", '{"to":"ops"}')).toMatchObject({ code: 1, stderr: expect.stringContaining("error: --callback-data needs --callback-queue and --callback-name") });
      expect((await view.listBatches({})).items).toHaveLength(1);
      const { id } = await json("batch-create");
      await cli("enqueue", "q", "x", "--batch", id);
      expect(await cli("batch-show", id)).toMatchObject({ code: 0, stdout: `batch ${id} (open), 1 job\nSTATE    JOBS\nwaiting  1\n` });
      expect(await json("batch-close", id)).toMatchObject({ id, state: "running", closedAt: expect.any(Number) });
      expect(await json("batch-cancel", id)).toMatchObject({ id, state: "cancelled", counts: { cancelled: 1 } });
      expect(await json("batch-retry", id)).toMatchObject({ id, state: "running", counts: { waiting: 1, cancelled: 0 } });
      vi.stubEnv("CONVEYOR_DEFAULT_MAX_OPEN_BATCHES", "0");
      const usage = await cli("tenants", "usage", "default");
      expect(usage.stdout).toMatch(/^open batches\s+2\s+unlimited$/m);
      expect(usage.stdout).toMatch(/^jobs in the largest open batch\s+1\s+100000 \(default\)$/m);
    });

    it("--help has a line for every batch command", async () => {
      const help = (await cli("--help")).stdout;
      for (const line of ["batch-create [--name n]", "batch-show <id>", "batch-list [--state s]", "batch-close <id>", "batch-cancel <id>", "batch-retry <id>", "[--batch id]"]) expect(help).toContain(line);
    });
  });
}
