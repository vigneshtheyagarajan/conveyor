// Handlers for test/integration/transfer-cli.test.ts: whatever the migrated jobs need.
export default {
  step: ({ job }) => ({ step: job.flowKey }),
  report: () => "reported",
  x: () => "ok",
};
