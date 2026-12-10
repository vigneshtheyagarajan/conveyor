import { describe, expect, it } from "vitest";
import { DEFAULT_CONFIG, loadConfig, quotaDefaults, redactUrl, validateConfig } from "../../src/core/config.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { jobLogCaps } from "../../src/core/job-logs.js";

describe("loadConfig", () => {
  it("uses the defaults when nothing is set", () => {
    expect(loadConfig({})).toEqual(DEFAULT_CONFIG);
  });

  it("matches the documented defaults", () => {
    expect(DEFAULT_CONFIG).toEqual({
      dbPath: "./conveyor.db",
      host: "127.0.0.1",
      port: 7420,
      logLevel: "info",
      leaseMs: 30_000,
      heartbeatMs: 10_000,
      workerTimeoutMs: 30_000,
      drainTimeoutMs: 300_000,
      maxWorkers: 0,
      maxLabelsPerJob: 32,
      workerRetentionMs: 7 * 24 * 60 * 60 * 1000,
      reaperIntervalMs: 5_000,
      schedulerIntervalMs: 1_000,
      webhookTimeoutMs: 5_000,
      webhookMaxAttempts: 5,
      webhookRetryBaseMs: 2_000,
      webhookRetryMaxMs: 300_000,
      retentionMs: 7 * 24 * 60 * 60 * 1000,
      retentionBatchSize: 1000,
      retentionIntervalMs: 60_000,
      eventRetentionMs: 7 * 24 * 60 * 60 * 1000,
      eventMaxRows: 1_000_000,
      eventPollMs: 250,
      eventBacklogWarnMs: 600_000,
      streamMaxConnections: 100,
      streamMaxPerTenant: 50,
      streamMaxBufferBytes: 1_048_576,
      streamHeartbeatMs: 15_000,
      metricsMaxQueues: 100,
      metricsMaxGroups: 50,
      bulkMaxCallsPerMinute: 60,
      maxPayloadBytes: 262_144,
      databaseUrl: null,
      databaseSchema: "conveyor",
      databasePoolSize: 10,
      databaseConnectTimeoutMs: 10_000,
      databaseStatementTimeoutMs: 30_000,
      databaseIdleInTransactionTimeoutMs: 60_000,
      autoMigrate: true,
      databaseListen: true,
      maxResultBytes: 262_144,
      batchMaxJobs: 10_000,
      batchOperationMaxJobs: 10_000,
      defaultMaxOpenBatches: 1000,
      defaultMaxJobsPerBatch: 100_000,
      insecureDisableAuth: false,
      allowedHosts: [],
      webhookAllowPrivate: false,
      webhookRequireHttps: false,
      httpHeadersTimeoutMs: 10_000,
      httpRequestTimeoutMs: 30_000,
      httpKeepAliveTimeoutMs: 5_000,
      httpMaxConnections: 1000,
      cursorSecret: null,
      auditRetentionMs: 90 * 24 * 60 * 60 * 1000,
      jobLogMaxLineBytes: 8192,
      jobLogMaxAttemptBytes: 1_048_576,
      jobLogMaxJobBytes: 4_194_304,
      jobLogMaxTenantBytes: 1_073_741_824,
      jobLogRetentionMs: 0,
      jobLogPageMaxBytes: 1_048_576,
      jobLogReadsPerSecond: 50,
      jobLogAppendsPerSecond: 200,
      breakerMaxQueues: 1000,
    });
  });

  it("reads every variable", () => {
    const config = loadConfig({
      CONVEYOR_DB: "/data/q.db",
      CONVEYOR_HOST: "0.0.0.0",
      CONVEYOR_PORT: "8080",
      CONVEYOR_LOG_LEVEL: "debug",
      CONVEYOR_LEASE_MS: "60000",
      CONVEYOR_HEARTBEAT_MS: "20000",
      CONVEYOR_WORKER_TIMEOUT_MS: "45000",
      CONVEYOR_DRAIN_TIMEOUT_MS: "90000",
      CONVEYOR_MAX_WORKERS: "25",
      CONVEYOR_MAX_LABELS_PER_JOB: "8",
      CONVEYOR_WORKER_RETENTION_MS: "0",
      CONVEYOR_REAPER_INTERVAL_MS: "1000",
      CONVEYOR_SCHEDULER_INTERVAL_MS: "500",
      CONVEYOR_WEBHOOK_TIMEOUT_MS: "2500",
      CONVEYOR_WEBHOOK_MAX_ATTEMPTS: "3",
      CONVEYOR_WEBHOOK_RETRY_BASE_MS: "100",
      CONVEYOR_WEBHOOK_RETRY_MAX_MS: "5000",
      CONVEYOR_RETENTION_MS: "0",
      CONVEYOR_RETENTION_BATCH: "500",
      CONVEYOR_RETENTION_INTERVAL_MS: "30000",
      CONVEYOR_EVENT_RETENTION_MS: "3600000",
      CONVEYOR_EVENT_MAX_ROWS: "0",
      CONVEYOR_EVENT_POLL_MS: "50",
      CONVEYOR_EVENT_BACKLOG_WARN_MS: "0",
      CONVEYOR_STREAM_MAX_CONNECTIONS: "5",
      CONVEYOR_STREAM_MAX_PER_TENANT: "3",
      CONVEYOR_STREAM_MAX_BUFFER_BYTES: "65536",
      CONVEYOR_STREAM_HEARTBEAT_MS: "1000",
      CONVEYOR_METRICS_MAX_QUEUES: "20",
      CONVEYOR_METRICS_MAX_GROUPS: "0",
      CONVEYOR_BULK_MAX_CALLS_PER_MINUTE: "0",
      CONVEYOR_MAX_PAYLOAD_BYTES: "1024",
      CONVEYOR_DATABASE_SCHEMA: "jobs_q",
      CONVEYOR_DATABASE_POOL_SIZE: "25",
      CONVEYOR_DATABASE_URL: "postgres://app:secret@db.internal:5432/jobs",
      CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS: "2500",
      CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS: "0",
      CONVEYOR_DATABASE_IDLE_IN_TRANSACTION_TIMEOUT_MS: "5000",
      CONVEYOR_AUTO_MIGRATE: "false",
      CONVEYOR_DATABASE_LISTEN: "false",
      CONVEYOR_MAX_RESULT_BYTES: "2048",
      CONVEYOR_BATCH_MAX_JOBS: "500",
      CONVEYOR_BATCH_OPERATION_MAX_JOBS: "250",
      CONVEYOR_DEFAULT_MAX_OPEN_BATCHES: "0",
      CONVEYOR_DEFAULT_MAX_JOBS_PER_BATCH: "500",
      CONVEYOR_ALLOWED_HOSTS: "queue.internal, Conveyor.Example.com",
      CONVEYOR_WEBHOOK_ALLOW_PRIVATE: "true",
      CONVEYOR_WEBHOOK_REQUIRE_HTTPS: "1",
      CONVEYOR_HTTP_HEADERS_TIMEOUT_MS: "2000",
      CONVEYOR_HTTP_REQUEST_TIMEOUT_MS: "4000",
      CONVEYOR_HTTP_KEEP_ALIVE_TIMEOUT_MS: "1000",
      CONVEYOR_HTTP_MAX_CONNECTIONS: "50",
      CONVEYOR_CURSOR_SECRET: "0123456789abcdef0123456789abcdef",
      CONVEYOR_AUDIT_RETENTION_MS: "0",
      CONVEYOR_JOB_LOG_MAX_LINE_BYTES: "1024",
      CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES: "65536",
      CONVEYOR_JOB_LOG_MAX_JOB_BYTES: "131072",
      CONVEYOR_JOB_LOG_MAX_TENANT_BYTES: "10485760",
      CONVEYOR_JOB_LOG_RETENTION_MS: "86400000",
      CONVEYOR_JOB_LOG_PAGE_MAX_BYTES: "65536",
      CONVEYOR_JOB_LOG_READS_PER_SECOND: "5",
      CONVEYOR_JOB_LOG_APPENDS_PER_SECOND: "20",
      CONVEYOR_BREAKER_MAX_QUEUES: "250",
    });
    expect(config).toEqual({
      dbPath: "/data/q.db",
      host: "0.0.0.0",
      port: 8080,
      logLevel: "debug",
      leaseMs: 60_000,
      heartbeatMs: 20_000,
      workerTimeoutMs: 45_000,
      drainTimeoutMs: 90_000,
      maxWorkers: 25,
      maxLabelsPerJob: 8,
      workerRetentionMs: 0,
      reaperIntervalMs: 1000,
      schedulerIntervalMs: 500,
      webhookTimeoutMs: 2500,
      webhookMaxAttempts: 3,
      webhookRetryBaseMs: 100,
      webhookRetryMaxMs: 5000,
      retentionMs: 0,
      retentionBatchSize: 500,
      retentionIntervalMs: 30_000,
      eventRetentionMs: 3_600_000,
      eventMaxRows: 0,
      eventPollMs: 50,
      eventBacklogWarnMs: 0,
      streamMaxConnections: 5,
      streamMaxPerTenant: 3,
      streamMaxBufferBytes: 65_536,
      streamHeartbeatMs: 1000,
      metricsMaxQueues: 20,
      metricsMaxGroups: 0,
      bulkMaxCallsPerMinute: 0,
      maxPayloadBytes: 1024,
      databaseSchema: "jobs_q",
      databasePoolSize: 25,
      databaseUrl: "postgres://app:secret@db.internal:5432/jobs",
      databaseConnectTimeoutMs: 2500,
      databaseStatementTimeoutMs: 0,
      databaseIdleInTransactionTimeoutMs: 5000,
      autoMigrate: false,
      databaseListen: false,
      maxResultBytes: 2048,
      batchMaxJobs: 500,
      batchOperationMaxJobs: 250,
      defaultMaxOpenBatches: 0,
      defaultMaxJobsPerBatch: 500,
      insecureDisableAuth: false,
      allowedHosts: ["queue.internal", "Conveyor.Example.com"],
      webhookAllowPrivate: true,
      webhookRequireHttps: true,
      httpHeadersTimeoutMs: 2000,
      httpRequestTimeoutMs: 4000,
      httpKeepAliveTimeoutMs: 1000,
      httpMaxConnections: 50,
      cursorSecret: "0123456789abcdef0123456789abcdef",
      auditRetentionMs: 0,
      jobLogMaxLineBytes: 1024,
      jobLogMaxAttemptBytes: 65_536,
      jobLogMaxJobBytes: 131_072,
      jobLogMaxTenantBytes: 10_485_760,
      jobLogRetentionMs: 86_400_000,
      jobLogPageMaxBytes: 65_536,
      jobLogReadsPerSecond: 5,
      jobLogAppendsPerSecond: 20,
      breakerMaxQueues: 250,
    });
  });

  it("CONVEYOR_JOB_LOG_RETENTION_MS: 0 (keep lines as long as the job) or a positive number of ms", () => {
    expect(loadConfig({ CONVEYOR_JOB_LOG_RETENTION_MS: "0" }).jobLogRetentionMs).toBe(0);
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_RETENTION_MS: "-1" })).toThrow("CONVEYOR_JOB_LOG_RETENTION_MS must be a non-negative integer, got -1");
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_RETENTION_MS: "1d" })).toThrow("CONVEYOR_JOB_LOG_RETENTION_MS must be a non-negative integer, got 1d");
  });

  it("job log read and write bounds: a page's bytes (at least 1024) and per-tenant rates (1 to 1000000 a second); none can be turned off", () => {
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_PAGE_MAX_BYTES: "1023" })).toThrow("CONVEYOR_JOB_LOG_PAGE_MAX_BYTES must be an integer of at least 1024, got 1023");
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_PAGE_MAX_BYTES: "1MiB" })).toThrow("CONVEYOR_JOB_LOG_PAGE_MAX_BYTES must be an integer of at least 1024, got 1MiB");
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_READS_PER_SECOND: "0" })).toThrow("CONVEYOR_JOB_LOG_READS_PER_SECOND must be an integer from 1 to 1000000, got 0");
    expect(() => loadConfig({ CONVEYOR_JOB_LOG_APPENDS_PER_SECOND: "1000001" })).toThrow("CONVEYOR_JOB_LOG_APPENDS_PER_SECOND must be an integer from 1 to 1000000, got 1000001");
    expect(() => validateConfig({ ...DEFAULT_CONFIG, jobLogPageMaxBytes: 0 })).toThrow("jobLogPageMaxBytes must be an integer of at least 1024, got 0");
    expect(loadConfig({ CONVEYOR_JOB_LOG_PAGE_MAX_BYTES: "1024" }).jobLogPageMaxBytes).toBe(1024);
  });

  describe("job log caps", () => {
    it("refuses a cap outside its range, naming the variable", () => {
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_LINE_BYTES: "255" })).toThrow("CONVEYOR_JOB_LOG_MAX_LINE_BYTES must be an integer from 256 to 1048576, got 255");
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_LINE_BYTES: "1048577" })).toThrow("CONVEYOR_JOB_LOG_MAX_LINE_BYTES must be an integer from 256 to 1048576, got 1048577");
      // None of them can be turned off: logs stay bounded.
      for (const name of ["CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES", "CONVEYOR_JOB_LOG_MAX_JOB_BYTES", "CONVEYOR_JOB_LOG_MAX_TENANT_BYTES"]) {
        expect(() => loadConfig({ [name]: "0" }), name).toThrow(`${name} must be a positive integer, got 0`);
        expect(() => loadConfig({ [name]: "1.5" }), name).toThrow(`${name} must be a positive integer, got 1.5`);
      }
      expect(() => validateConfig({ ...DEFAULT_CONFIG, jobLogMaxJobBytes: 1.5 })).toThrow("jobLogMaxJobBytes must be a positive integer, got 1.5");
      // Below the line cap (at least 256) is refused by the order of the caps.
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES: "100" })).toThrow("jobLogMaxLineBytes (8192) must not be larger than jobLogMaxAttemptBytes (100)");
    });

    it("refuses a cap smaller than the one before it: line, attempt, job, tenant", () => {
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_LINE_BYTES: "4096", CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES: "4095" })).toThrow(
        "jobLogMaxLineBytes (4096) must not be larger than jobLogMaxAttemptBytes (4095)",
      );
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES: "8388608" })).toThrow("jobLogMaxAttemptBytes (8388608) must not be larger than jobLogMaxJobBytes (4194304)");
      expect(() => loadConfig({ CONVEYOR_JOB_LOG_MAX_JOB_BYTES: "2147483648" })).toThrow("jobLogMaxJobBytes (2147483648) must not be larger than jobLogMaxTenantBytes (1073741824)");
      // Equal is fine.
      expect(loadConfig({ CONVEYOR_JOB_LOG_MAX_LINE_BYTES: "4096", CONVEYOR_JOB_LOG_MAX_ATTEMPT_BYTES: "4096", CONVEYOR_JOB_LOG_MAX_JOB_BYTES: "4096", CONVEYOR_JOB_LOG_MAX_TENANT_BYTES: "4096" })).toMatchObject({
        jobLogMaxLineBytes: 4096,
        jobLogMaxTenantBytes: 4096,
      });
    });

    it("gives the caps as the stores take them", () => {
      expect(jobLogCaps(DEFAULT_CONFIG)).toEqual({ maxLineBytes: 8192, maxAttemptBytes: 1_048_576, maxJobBytes: 4_194_304, maxTenantBytes: 1_073_741_824 });
    });
  });

  it("refuses a cursor secret shorter than 32 characters", () => {
    expect(() => loadConfig({ CONVEYOR_CURSOR_SECRET: "short" })).toThrow("CONVEYOR_CURSOR_SECRET must be at least 32 characters");
  });

  describe("CONVEYOR_INSECURE_DISABLE_AUTH (the development opt-in)", () => {
    it.each(["127.0.0.1", "127.1.2.3", "localhost", "::1", "[::1]"])("is accepted when listening on %s", (host) => {
      expect(loadConfig({ CONVEYOR_INSECURE_DISABLE_AUTH: "true", CONVEYOR_HOST: host }).insecureDisableAuth).toBe(true);
    });

    it.each(["0.0.0.0", "::", "10.0.0.5", "192.168.1.2", "conveyor.example.com"])("is refused when listening on %s", (host) => {
      expect(() => loadConfig({ CONVEYOR_INSECURE_DISABLE_AUTH: "true", CONVEYOR_HOST: host })).toThrow(
        `CONVEYOR_INSECURE_DISABLE_AUTH is only allowed when listening on a loopback address (localhost, 127.0.0.1, ::1), not ${host}`,
      );
    });

    it("is refused when --host (an override) moves the server off loopback", () => {
      expect(() => loadConfig({ CONVEYOR_INSECURE_DISABLE_AUTH: "true" }, { host: "0.0.0.0" })).toThrow("only allowed when listening on a loopback address");
    });

    it("is off unless set, and only takes true or false", () => {
      expect(loadConfig({}).insecureDisableAuth).toBe(false);
      expect(() => loadConfig({ CONVEYOR_INSECURE_DISABLE_AUTH: "yes" })).toThrow("CONVEYOR_INSECURE_DISABLE_AUTH must be true or false, got yes");
    });
  });

  it("refuses a headers timeout longer than the request timeout, and an empty host list", () => {
    expect(() => loadConfig({ CONVEYOR_HTTP_HEADERS_TIMEOUT_MS: "5000", CONVEYOR_HTTP_REQUEST_TIMEOUT_MS: "1000" })).toThrow(
      "httpHeadersTimeoutMs (5000) must not be longer than httpRequestTimeoutMs (1000)",
    );
    expect(() => loadConfig({ CONVEYOR_ALLOWED_HOSTS: " , " })).toThrow("CONVEYOR_ALLOWED_HOSTS must list host names");
  });

  it("lets explicit overrides win over the environment", () => {
    const config = loadConfig({ CONVEYOR_PORT: "8080", CONVEYOR_DB: "env.db" }, { port: 9000, dbPath: "cli.db" });
    expect(config.port).toBe(9000);
    expect(config.dbPath).toBe("cli.db");
  });

  it("treats an empty numeric variable as unset", () => {
    expect(loadConfig({ CONVEYOR_PORT: "" }).port).toBe(7420);
  });

  it.each(["abc", "-1", "Infinity", "NaN", "1.5", "1e3", "0x10", "0", "2147483648", " "])("rejects %j as a lease time", (raw) => {
    expect(() => loadConfig({ CONVEYOR_LEASE_MS: raw })).toThrow(`CONVEYOR_LEASE_MS must be an integer from 1 to 2147483647, got ${raw}`);
  });

  // Whole numbers only, in the range each setting can use: the timer settings are limited to
  // what a timer can wait, and 0 is only accepted where it means something.
  it.each<[string, string, string]>([
    ["CONVEYOR_PORT", "65536", "an integer from 0 to 65535"],
    ["CONVEYOR_PORT", "80.5", "an integer from 0 to 65535"],
    ["CONVEYOR_HEARTBEAT_MS", "0", "an integer from 1 to 2147483647"],
    ["CONVEYOR_REAPER_INTERVAL_MS", "2147483648", "an integer from 1 to 2147483647"],
    ["CONVEYOR_SCHEDULER_INTERVAL_MS", "0.5", "an integer from 1 to 2147483647"],
    ["CONVEYOR_WEBHOOK_TIMEOUT_MS", "-5", "an integer from 1 to 2147483647"],
    ["CONVEYOR_WEBHOOK_MAX_ATTEMPTS", "0", "a positive integer"],
    ["CONVEYOR_RETENTION_MS", "1.5", "a non-negative integer"],
    ["CONVEYOR_MAX_PAYLOAD_BYTES", "0", "a positive integer"],
    ["CONVEYOR_MAX_PAYLOAD_BYTES", "99999999999999999999", "a positive integer"],
    ["CONVEYOR_BATCH_MAX_JOBS", "0", "an integer from 1 to 100000"],
    ["CONVEYOR_BATCH_MAX_JOBS", "100001", "an integer from 1 to 100000"],
    ["CONVEYOR_BATCH_OPERATION_MAX_JOBS", "0", "an integer from 1 to 100000"],
    ["CONVEYOR_BATCH_OPERATION_MAX_JOBS", "100001", "an integer from 1 to 100000"],
  ])("rejects %s=%j", (key, raw, what) => {
    expect(() => loadConfig({ [key]: raw })).toThrow(`${key} must be ${what}, got ${raw}`);
  });

  it("accepts only a PostgreSQL URL in CONVEYOR_DATABASE_URL, and never shows its password", () => {
    expect(loadConfig({ CONVEYOR_DATABASE_URL: "postgresql://localhost/db" }).databaseUrl).toBe("postgresql://localhost/db");
    expect(loadConfig({ CONVEYOR_DATABASE_URL: "" }).databaseUrl).toBeNull(); // empty means unset: SQLite
    for (const bad of ["postgress://u:hunter2@h/db", "mysql://h/db", "./conveyor.db", "sqlite:///tmp/x.db"]) {
      const err = (() => {
        try {
          loadConfig({ CONVEYOR_DATABASE_URL: bad });
        } catch (e) {
          return (e as Error).message;
        }
      })();
      expect(err).toMatch(/^CONVEYOR_DATABASE_URL must be a postgres:\/\/ or postgresql:\/\/ URL, got .*; unset it to use SQLite$/);
      expect(err).not.toContain("hunter2");
    }
    expect(redactUrl("postgres://app:s3cret@db:5432/x?sslmode=require")).toBe("postgres://app:***@db:5432/x?sslmode=require");
    expect(redactUrl("postgres://db/x")).toBe("postgres://db/x");
  });

  it.each<[string, boolean]>([
    ["false", false],
    ["0", false],
    ["FALSE", false],
    ["true", true],
    ["1", true],
  ])("reads CONVEYOR_AUTO_MIGRATE=%s", (raw, expected) => {
    expect(loadConfig({ CONVEYOR_AUTO_MIGRATE: raw }).autoMigrate).toBe(expected);
  });

  it("refuses anything else in CONVEYOR_AUTO_MIGRATE, and checks the timeouts", () => {
    expect(() => loadConfig({ CONVEYOR_AUTO_MIGRATE: "no" })).toThrow("CONVEYOR_AUTO_MIGRATE must be true or false, got no");
    expect(() => loadConfig({ CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS: "0" })).toThrow("CONVEYOR_DATABASE_CONNECT_TIMEOUT_MS must be an integer from 1 to 2147483647, got 0");
    expect(() => loadConfig({ CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS: "1.5" })).toThrow("CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS must be an integer from 0 to 2147483647");
  });

  it("checks the PostgreSQL schema name and pool size", () => {
    expect(() => loadConfig({ CONVEYOR_DATABASE_SCHEMA: "Jobs-Q" })).toThrow('CONVEYOR_DATABASE_SCHEMA: invalid PostgreSQL schema name "Jobs-Q"');
    expect(() => loadConfig({ CONVEYOR_DATABASE_POOL_SIZE: "0" })).toThrow("CONVEYOR_DATABASE_POOL_SIZE must be an integer from 1 to 1000, got 0");
    expect(() => loadConfig({}, { databaseSchema: "pg_catalog" })).toThrow('invalid PostgreSQL schema name "pg_catalog"');
    expect(loadConfig({ CONVEYOR_DATABASE_SCHEMA: "" }).databaseSchema).toBe("conveyor");
  });

  it("accepts 0 where it means something: any free port, and no retention", () => {
    expect(loadConfig({ CONVEYOR_PORT: "0", CONVEYOR_RETENTION_MS: "0" })).toMatchObject({ port: 0, retentionMs: 0 });
    expect(loadConfig({ CONVEYOR_HEARTBEAT_MS: " 200 " }).heartbeatMs).toBe(200);
  });

  it("checks settings given in code the same way", () => {
    expect(() => loadConfig({}, { leaseMs: 1500.5 })).toThrow("leaseMs must be an integer from 1 to 2147483647, got 1500.5");
    expect(() => validateConfig({ ...DEFAULT_CONFIG, retentionMs: -1 })).toThrow("retentionMs must be a non-negative integer, got -1");
    expect(() => validateConfig({ ...DEFAULT_CONFIG, maxPayloadBytes: Number.NaN })).toThrow("maxPayloadBytes must be a positive integer, got NaN");
    expect(() => new Conveyor({ store: new SqliteStore(), config: { heartbeatMs: 2 ** 31 } })).toThrow("heartbeatMs must be an integer from 1 to 2147483647");
    expect(() => validateConfig(DEFAULT_CONFIG)).not.toThrow();
  });

  it.each(["debug", "info", "warn", "error", "silent"])("accepts log level %s", (level) => {
    expect(loadConfig({ CONVEYOR_LOG_LEVEL: level }).logLevel).toBe(level);
  });

  it("rejects an unknown log level", () => {
    expect(() => loadConfig({ CONVEYOR_LOG_LEVEL: "verbose" })).toThrow("invalid CONVEYOR_LOG_LEVEL: verbose");
  });

  it("requires the heartbeat to be shorter than the lease", () => {
    expect(() => loadConfig({ CONVEYOR_LEASE_MS: "1000", CONVEYOR_HEARTBEAT_MS: "1000" })).toThrow(
      "heartbeatMs must be smaller than leaseMs",
    );
    expect(() => loadConfig({}, { heartbeatMs: 40_000 })).toThrow("heartbeatMs must be smaller than leaseMs");
    expect(loadConfig({ CONVEYOR_LEASE_MS: "1000", CONVEYOR_HEARTBEAT_MS: "999" }).heartbeatMs).toBe(999);
  });

  // Regression (was part of KB-6): an empty CONVEYOR_DB opened a throwaway temporary SQLite
  // database and an empty CONVEYOR_HOST made the API listen on every interface. A blank
  // `CONVEYOR_DB=` line in an .env file was enough.
  it("the worker timeout: 30 seconds by default, CONVEYOR_WORKER_TIMEOUT_MS, a positive whole number, longer than the heartbeat", () => {
    expect(loadConfig({}).workerTimeoutMs).toBe(30_000);
    expect(loadConfig({ CONVEYOR_WORKER_TIMEOUT_MS: "12000" }).workerTimeoutMs).toBe(12_000);
    expect(loadConfig({ CONVEYOR_WORKER_TIMEOUT_MS: "" }).workerTimeoutMs).toBe(30_000);
    expect(loadConfig({}, { workerTimeoutMs: 90_000 }).workerTimeoutMs).toBe(90_000);
    for (const bad of ["0", "-1", "1.5", "30s", String(2 ** 31)]) {
      expect(() => loadConfig({ CONVEYOR_WORKER_TIMEOUT_MS: bad }), bad).toThrow(`CONVEYOR_WORKER_TIMEOUT_MS must be an integer from 1 to ${2 ** 31 - 1}, got ${bad}`);
    }
    expect(() => validateConfig({ ...DEFAULT_CONFIG, workerTimeoutMs: 0 })).toThrow("workerTimeoutMs must be an integer from 1 to");
    // A worker heartbeating on time must never look stale in between.
    expect(() => loadConfig({ CONVEYOR_HEARTBEAT_MS: "10000", CONVEYOR_WORKER_TIMEOUT_MS: "10000" })).toThrow("heartbeatMs must be smaller than workerTimeoutMs");
    expect(loadConfig({ CONVEYOR_HEARTBEAT_MS: "10000", CONVEYOR_WORKER_TIMEOUT_MS: "10001" }).workerTimeoutMs).toBe(10_001);
  });

  it("the drain timeout: 5 minutes by default, CONVEYOR_DRAIN_TIMEOUT_MS, a positive whole number", () => {
    expect(loadConfig({}).drainTimeoutMs).toBe(300_000);
    expect(loadConfig({ CONVEYOR_DRAIN_TIMEOUT_MS: "60000" }).drainTimeoutMs).toBe(60_000);
    expect(loadConfig({ CONVEYOR_DRAIN_TIMEOUT_MS: "" }).drainTimeoutMs).toBe(300_000);
    expect(loadConfig({}, { drainTimeoutMs: 1 }).drainTimeoutMs).toBe(1);
    for (const bad of ["0", "-5", "2.5", "5m", String(2 ** 31)]) {
      expect(() => loadConfig({ CONVEYOR_DRAIN_TIMEOUT_MS: bad }), bad).toThrow(`CONVEYOR_DRAIN_TIMEOUT_MS must be an integer from 1 to ${2 ** 31 - 1}, got ${bad}`);
    }
    expect(() => validateConfig({ ...DEFAULT_CONFIG, drainTimeoutMs: 0 })).toThrow("drainTimeoutMs must be an integer from 1 to");
  });

  it("the worker quotas' deployment defaults: CONVEYOR_MAX_WORKERS (0, unlimited) and CONVEYOR_MAX_LABELS_PER_JOB (32, at most 32)", () => {
    expect(loadConfig({})).toMatchObject({ maxWorkers: 0, maxLabelsPerJob: 32 });
    expect(loadConfig({ CONVEYOR_MAX_WORKERS: "3", CONVEYOR_MAX_LABELS_PER_JOB: "0" })).toMatchObject({ maxWorkers: 3, maxLabelsPerJob: 0 });
    expect(() => loadConfig({ CONVEYOR_MAX_LABELS_PER_JOB: "33" })).toThrow("CONVEYOR_MAX_LABELS_PER_JOB must be an integer from 0 to 32, got 33");
    expect(() => loadConfig({ CONVEYOR_MAX_WORKERS: "-1" })).toThrow("CONVEYOR_MAX_WORKERS must be a non-negative integer, got -1");
    expect(() => validateConfig({ ...DEFAULT_CONFIG, maxLabelsPerJob: 1.5 })).toThrow("maxLabelsPerJob must be an integer from 0 to 32");
  });

  it("the worker retention: 7 days by default, CONVEYOR_WORKER_RETENTION_MS, 0 keeps them forever", () => {
    expect(loadConfig({}).workerRetentionMs).toBe(604_800_000);
    expect(loadConfig({ CONVEYOR_WORKER_RETENTION_MS: "0" }).workerRetentionMs).toBe(0);
    expect(loadConfig({ CONVEYOR_WORKER_RETENTION_MS: "3600000" }).workerRetentionMs).toBe(3_600_000);
    expect(() => loadConfig({ CONVEYOR_WORKER_RETENTION_MS: "-1" })).toThrow("CONVEYOR_WORKER_RETENTION_MS must be a non-negative integer, got -1");
    expect(() => validateConfig({ ...DEFAULT_CONFIG, workerRetentionMs: 1.5 })).toThrow("workerRetentionMs must be a non-negative integer");
  });

  it("treats an empty CONVEYOR_DB as unset", () => {
    expect(loadConfig({ CONVEYOR_DB: "" }).dbPath).toBe("./conveyor.db");
  });

  it("treats an empty CONVEYOR_HOST as unset (never every interface)", () => {
    expect(loadConfig({ CONVEYOR_HOST: "" }).host).toBe("127.0.0.1");
  });

  // Regression (was KB-6): an empty CONVEYOR_LOG_LEVEL stopped the process from starting.
  it("treats an empty CONVEYOR_LOG_LEVEL as unset", () => {
    expect(loadConfig({ CONVEYOR_LOG_LEVEL: "" }).logLevel).toBe("info");
  });
});

describe("quotaDefaults", () => {
  it("the deployment's batch quota defaults, 0 meaning unlimited (null)", () => {
    expect(quotaDefaults(DEFAULT_CONFIG)).toEqual({ maxOpenBatches: 1000, maxJobsPerBatch: 100000, maxWorkers: null, maxLabelsPerJob: 32 });
    expect(quotaDefaults({ defaultMaxOpenBatches: 0, defaultMaxJobsPerBatch: 0 })).toEqual({ maxOpenBatches: null, maxJobsPerBatch: null });
    expect(quotaDefaults({ defaultMaxOpenBatches: 3, defaultMaxJobsPerBatch: 0 })).toEqual({ maxOpenBatches: 3, maxJobsPerBatch: null });
  });
});
