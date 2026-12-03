// Handlers for the multi-process isolation test's CLI worker (conveyor worker --tenant ...):
// each result says which worker ran the job and which tenant the job said it belonged to.
export default {
  // 15 ms of work, so that jobs of both tenants are running at the same time.
  work: async ({ job }) => (await new Promise((r) => setTimeout(r, 15)), { worker: process.env.WORKER_LABEL, sawTenant: job.tenantId }),
};
