# Security

How Conveyor decides who a request is and what it may touch, what tenant isolation protects
against and what it doesn't, the limits it enforces, and how to deploy it. Design details are in
[architecture.md](architecture.md). The upgrade from the last release is in
[upgrading.md](upgrading.md).

## Threat model

**What is protected:** each tenant's jobs (payloads, results, errors, history), flows, queues and
their settings, schedules, webhooks (URLs and secrets), API tokens, quotas and audit log.

**Against whom:**

- **A client of one tenant** (any token of tenant A, admin included) trying to read, change or
  learn about tenant B: B's jobs, schedules, webhooks, flows and tokens, or whether they exist.
  Every API request works in its token's tenant only. Every SQL statement of a tenant's store view
  binds that tenant; `docs/sql-audit.md` lists them all and a test fails on one that doesn't. An id
  of B's gets exactly the response of an id that doesn't exist (same status, same body). Queue
  names, unique keys, schedule names and flow keys are per tenant. A worker claims and wakes for
  its own tenant's jobs only. A webhook sees its own tenant's events only. Cursors are bound to the
  tenant. `test/integration/tenant-contract.ts` and `api-tenants.test.ts` check this on SQLite and
  PostgreSQL.
- **An unauthenticated client on the network**: every route but `/health` needs a token, whether
  or not one exists yet.
- **A web page in a user's browser** attacking a server the user can reach (a local one): DNS
  rebinding (`Host` allowlist), cross-site requests (`Origin` refused, JSON-only bodies).
- **A tenant using Conveyor against others or the infrastructure**: webhook URLs can't reach
  internal addresses (SSRF), and quotas and input limits bound what one tenant can store.

**What it does not protect against:**

- **Anyone with the database or the CLI.** The CLI works on the database directly, for every
  tenant, and so does any process with the database's credentials. That includes a `conveyor worker`
  process: it belongs to one tenant, but its connection could reach all of them. A tenant that
  runs its own handler code should use the HTTP worker protocol (`/v1/leases`, see
  `examples/http-worker.mjs`) with its own token, not a database connection.
- **A system token's holder.** It can create tenants, suspend them, change quotas, and mint an
  admin token for any tenant, which then reads and changes that tenant's data. Treat system tokens
  like database credentials.
- **Side channels.** Responses for another tenant's id and a missing id are the same, but their
  timing isn't guaranteed to be. Both are indexed lookups that find nothing for the caller, but one
  reads a row and discards it. Job ids are time-ordered (they reveal when a job was created), not
  secret.
- **Noisy neighbours.** Tenants share the database, its connections and its locks. Quotas bound
  stored rows and enqueue rates, and promotion and retention take a fair share per tenant. Bulk
  calls and event streams have a per-tenant limit in each process. CPU, I/O, claims, the reaper,
  the other sweeps and list queries are not partitioned: a filter that reads many jobs to find few
  costs what it costs, up to PostgreSQL's statement timeout (see
  [tags.md](tags.md#abuse-and-limits)).
- **Data at rest.** Payloads, results and webhook secrets are stored as given, unencrypted. Token
  secrets are stored only as SHA-256 hashes. Exports (`conveyor export`) contain every tenant's
  data, webhook secrets and token hashes; the file is created with mode 0600.
- **Transport.** The server speaks plain HTTP. Put TLS in front of it.

## How a request's tenant is decided

From its token, and from nothing else. No header, query parameter or body field names a tenant;
such fields are ignored. For each request the server:

1. reads `Authorization: Bearer <secret>` and hashes the secret;
2. looks the hash up in one statement (`findCredential`): a tenant's token together with its
   tenant's status, or a system token;
3. refuses, or continues with the token's tenant:

| Case | Response |
| --- | --- |
| no token, a malformed header, an unknown, revoked or expired token | `401 unauthorized` |
| a tenant token whose tenant no longer exists | `401 unauthorized` |
| a tenant token whose tenant is suspended | `403 tenant_unavailable`, on every route |
| a token without the route's scope | `403 forbidden` |
| a system token on a tenant route; a tenant token (even `admin`) on a system route | `403 forbidden` |

The handler then gets that tenant's services (its store view, broker, scheduler, webhooks) and
nothing else.

## Token kinds and scopes

**Tenant tokens** belong to one tenant, created with `POST /v1/tokens` (by that tenant's admin),
`POST /v1/tenants/:id/tokens` (by a system token) or `conveyor tokens create --tenant <id>`.
Secrets start with `cvy_`. Scopes:

| Scope | Allows |
| --- | --- |
| `jobs:read` | reading jobs (and their logs), flows, queues, schedules, usage, registered workers, unroutable jobs, concurrency group limits and what full groups hold back, and why a job hasn't started (`/v1/jobs/:id/explain`) |
| `jobs:write` | enqueueing, cancelling and retrying jobs and flows, triggering schedules |
| `workers` | the lease protocol (`/v1/leases`, heartbeat, progress, complete, fail, release, and a job's log lines: `POST /v1/jobs/:id/logs`), and registering a worker and its registry heartbeat (`POST /v1/workers`, `/v1/workers/:id/heartbeat`). The registry trusts the labels a worker gives: a token with this scope can register any labels in its tenant |
| `metrics` | `GET /metrics` |
| `admin` | all of the above, plus queue settings, concurrency group limits (set, remove), schedules, webhooks, tokens, draining and resuming workers, and the tenant's audit log |

**System tokens** belong to no tenant and have no scopes. They manage tenants (`/v1/tenants`:
create, list, suspend, resume, quotas, usage), mint tenant tokens, and read the whole audit log.
They get `403` on every tenant route: they can't read or write any tenant's jobs. They are
created only from the CLI (`conveyor tokens create <name> --system`), never through the API, and
their secrets start with `cvys_` (the prefix makes a leaked one easy to recognise; it grants
nothing).

Secrets are shown once, at creation. Only their SHA-256 hash is stored. `lastUsedAt` is updated
at most once a minute.

**Development only:** `CONVEYOR_INSECURE_DISABLE_AUTH=true` serves the API without tokens, as the
default tenant (and the system routes open). It is refused unless the server listens on a
loopback address.

## Token expiry and rotation

- A tenant token can expire (`expiresAt` on create, `--expires-in` on the CLI). It is refused from
  its next request after that.
- **Rotation** (`POST /v1/tokens/:id/rotate`, `conveyor token-rotate`) makes a new secret with the
  same name and scopes. The old one keeps working for `graceSeconds` (default 0, at most 7 days),
  then stops. A token is rotated once. Two rotations at the same moment give one new token.
- **Revocation** (`DELETE /v1/tokens/:id`, `conveyor tokens revoke`) applies from the next request.
- System tokens can expire too (`--expires-in`) and are revoked with
  `conveyor tokens revoke <id> --system`. They aren't rotated: create a new one, then revoke the old.

## Webhooks

**Signing.** Each delivery carries `conveyor-signature: t=<unix seconds>,v1=<hex>`. `v1` is
HMAC-SHA256 of `"<t>.<raw body>"` with the webhook's secret. `verifyWebhook(secret, body, header)`
parses the header strictly, compares in constant time, and refuses a timestamp more than 300
seconds from now. A captured delivery can be replayed within that window, so deduplicate on the
body's `id`. Secrets you supply are 32-256 bytes (generated ones are random). Rotating one (`POST /v1/webhooks/:id/rotate-secret`) signs
with both the new and the old secret for a grace period (default 24 hours, at most 30 days).

**Where deliveries may go (SSRF).** A URL must be `http` or `https` (`https` only with
`CONVEYOR_WEBHOOK_REQUIRE_HTTPS=true`), without credentials, at most 2048 characters. Loopback,
private, link-local, cloud metadata, CGNAT, unique-local, multicast and unspecified addresses are
refused, in every notation: decimal, hex and octal IPv4, IPv6, IPv4-mapped and NAT64. The check is
made at registration and again at every delivery, on the address actually connected to, so DNS
rebinding fails. Redirects are not followed (a 3xx is a failed attempt), and response bodies are
not read. `CONVEYOR_WEBHOOK_ALLOW_PRIVATE=true` turns the address check off, for development only.
A webhook receives only its own tenant's events.

## The HTTP server

The server refuses, whatever the token:

- a `Host` that isn't one of its names: `421`. The names are `CONVEYOR_ALLOWED_HOSTS`, or by
  default `localhost`, `127.0.0.1`, `::1` and `CONVEYOR_HOST`. `/health` answers any `Host`;
- a request with an `Origin` naming another host: `403`;
- a `POST`, `PUT` or `PATCH` whose `Content-Type` isn't `application/json`: `415`;
- a request target that isn't a plain path (`//x`, `.` or `..` segments, backslashes,
  absolute-form): `400`;
- slow or surplus connections: header and request timeouts, a keep-alive timeout, at most
  `CONVEYOR_HTTP_MAX_CONNECTIONS` connections, 100 headers, 16 KiB of headers.

An `x-request-id` of up to 128 simple characters is echoed and logged, and recorded in the audit
log; any other value is replaced by a generated id.

## Input limits

| What | Limit |
| --- | --- |
| request body | 4 × `CONVEYOR_MAX_PAYLOAD_BYTES` (413 above) |
| job payload, schedule payload | `CONVEYOR_MAX_PAYLOAD_BYTES` of JSON (default 256 KiB) |
| job result | `CONVEYOR_MAX_RESULT_BYTES` (default 256 KiB) |
| error text | 8 KiB (cut and marked `[truncated]`) |
| JSON nesting | refused (400) beyond what can be stored |
| queue, job and schedule names | 1-128 of `A-Z a-z 0-9 _ . : -`, starting with a letter or digit |
| tenant ids | 1-63 of `a-z 0-9 _ -`, starting with a letter or digit |
| bulk enqueue, flow jobs, dependencies per job | 1000 each |
| job and schedule tags | 10 per job (or schedule), each 1-64 of `A-Z a-z 0-9 _ . : -`, starting with a letter or digit |
| tags in a filter (`GET /v1/jobs?tags=`, bulk actions, a webhook's `tags`, `GET /v1/events?tags=`) | 5 |
| jobs changed by one bulk action call (`limit`) | 1-500 (default 100), dependents included; a filter with no condition needs `all: true` |
| bulk preview | counts up to 10000 ("more than" beyond), shows at most 100 jobs |
| bulk calls (previews and batches) | `CONVEYOR_BULK_MAX_CALLS_PER_MINUTE` (60) per tenant per minute, per process (429 `limit_exceeded`, `Retry-After`) |
| changes of one job's tags | 100 (`MAX_TAG_CHANGES_PER_JOB`; 429 `limit_exceeded` from then on) |
| event streams | `CONVEYOR_STREAM_MAX_CONNECTIONS` (100) per process (503), `CONVEYOR_STREAM_MAX_PER_TENANT` (50) of them per tenant (429) |
| queues per claim | 1-100 |
| concurrency keys (jobs, schedules, group limits, the job list filter) | 1-256 characters, no NUL |
| a group's `limit` | a whole number from 1 to 2^53 - 1 |
| held-back view (`/v1/queues/:name/held`) | at most 500 groups (`limit`), each counted up to 100,000 waiting jobs (`countCap`) |
| webhook queues, URL length | 100, 2048 characters |
| page size | 500 |

## Cursors

List cursors (`nextCursor` of `/v1/jobs`, `/dependencies`, `/dependents`, `/logs`, `/v1/group-limits` and `/v1/audit`) are
opaque and signed with HMAC-SHA256. They are bound to the caller (a tenant, or the system), the
list and its filters. A cursor from another tenant, another list, other filters, an edited cursor
or a raw id gets `400`. The key is `CONVEYOR_CURSOR_SECRET` (at least 32 characters). Without it,
each server process makes its own key, and a cursor works only on the process that issued it,
until it restarts. **Set it when several servers share a database**, and keep it secret: with it,
anyone can make cursors (though only positions in lists the caller may read anyway).

## Quotas

Per tenant, set only by system tokens (`PATCH /v1/tenants/:id`) or the CLI
(`conveyor tenants quota`): max unfinished jobs, schedules, webhooks, usable tokens, and jobs
created per minute. Unset is unlimited, for every tenant, `default` included. A write past a quota
gets `429 quota_exceeded`, naming the quota and its limit, and nothing of it is stored.

Limits are never cached: each write reads them in its own transaction, so a change applies to
the very next write on every server (`quota-races.test.ts` checks this across two stores on one
database). Each quota is checked in the same transaction as the write it limits. On PostgreSQL the tenant's
row is locked first, so concurrent writes can't both take the last slot; on SQLite the write lock
does the same. `test/integration/quota-races.test.ts` races them on both backends. Scheduled and
retried jobs count against the job quota. A schedule at its tenant's quota skips that run.
`GET /v1/usage` shows a tenant its counts, and `GET /v1/tenants/:id/usage` shows them to system
tokens.

## Audit log

Recorded: token create, rotate and revoke; tenant create, suspend, resume, quota and job log cap changes;
webhook create, secret rotation and delete; schedule create, update and delete; queue pause,
resume and settings changes; concurrency group limits set and removed; tags added to or removed from a job (`job.tag`, `job.untag`); bulk
actions, one entry per call, with the filter and the counts in `details` (`jobs.bulk_cancel`,
`jobs.bulk_retry`, `jobs.bulk_delete`). Each entry has the actor (a tenant's token id or a system token's
id, `cli`, or `library` for code calling the library directly), the tenant, the action, the
target's id, the time and the request id. A `queue.update` entry also has `changes`: each queue
setting it changed, with its old and new value (limits, the rate limit, the per-group limits,
priority aging; `null` for one that is unset), for example
`{"agingMs": {"from": null, "to": 600000}}`. No other entry has it. A group limit's entry has `details`: its key and its limit before and after
(values of a setting, never secrets or bodies; shown by `GET /v1/audit` and `conveyor audit`).

- Each entry is written **in the same transaction as the change**: a change that fails or doesn't
  happen leaves no entry, and a recorded change did happen.
- **No secrets, signatures or payloads.** The table has no column for them: `changes` holds only
  queue settings (numbers and `null`), never a job's payload or a token or webhook secret. Token
  secrets never reach the store anyway.
- **Append-only, enforced by the database** on both backends: a trigger refuses any update, and
  another refuses any delete of an entry at or after the retention cutoff (`audit_retention`, one
  row). The retention sweep, in one transaction, moves the cutoff forward (a trigger keeps it from
  moving back) to now minus `CONVEYOR_AUDIT_RETENTION_MS` (default 90 days; `0` keeps everything),
  then deletes the entries older than it, in batches of 500.
- **Reading it:** `GET /v1/audit` gives a tenant's admin token its own tenant's entries, and a
  system token everyone's (or one tenant's with `?tenant=`). `conveyor audit [--tenant id]
  [--action name] [--limit n]` reads it from the CLI.
- The database's owner can still get around it (move the cutoff forward, drop the triggers). The
  log records what Conveyor's own paths did; it is not tamper-proof against the database's owner.

## Known limits

- **Suspension takes effect per request in the API**, since each request reads the tenant's
  status. Other paths see it later:
  - A store view used directly (a `conveyor worker`, code using the library) checks the tenant's
    status at most every 2 seconds (`tenantCheckMs`), so a view opened before a suspension keeps
    working that long in other processes. In the process that suspended it, it stops at once.
  - Jobs running when their tenant is suspended can't report completion. Their leases are not
    reaped while the tenant is suspended; once it is resumed, expired leases are retried like a
    crashed worker's.
  - Suspension deletes nothing. Schedules don't fire, retention doesn't run and webhooks aren't
    delivered until the tenant is resumed.
- **Metrics are per tenant**: `/metrics` is served to a token's own tenant, counting that tenant's
  jobs, flows and webhook deliveries only (the folded samples carry the tenant of the event they
  came from). The log-wide and process-wide gauges (the event log's size, consumer backlogs, open
  streams, the process's counters) are shown to the server's own tenant (`default`) only, because
  they describe the whole installation. A system token has no metrics. The concurrency group
  gauges (`conveyor_group_*`) are the tenant's own groups, read in its tenant (`groupGauges`, in the
  tenant contract); their `key` label is the job's key as given, so a `metrics` token sees the keys
  of the tenant's limited groups (what `GET /v1/group-limits` shows a `jobs:read` token). Keep
  secrets and personal data out of keys, or give the `metrics` token only to whoever may see them.
- **The event log is tenant-scoped**: every event carries its tenant (never empty, never changed),
  and a tenant's webhooks, `GET /v1/events` streams and consumers receive that tenant's events
  only. Positions are one global order, so a tenant sees gaps in them: that leaks, at most, how
  many events other tenants wrote between two of its own, not what they are. The metrics folder is
  the one consumer that reads every tenant's events (a system consumer, `tenant_id = ''`).
- **Rate limits, group turns, per-group limits and aging** are per tenant and queue, kept in the
  database and shared by every process: no two tenants share a bucket or a turn, whatever their
  queues and groups are called.
- **Cross-tenant dependency edges** are refused twice: by the store (its parent lookup binds the
  tenant) and by the database (a trigger on `job_dependencies` refuses an edge whose child or
  parent belongs to another tenant). Other cross-table tenant links (history, deliveries) have no
  database guard of their own: they carry no tenant and reach it through their job or webhook.
- **The SQL audit** (`scripts/sql-audit.ts`) reads the stores' SQL with patterns, not a SQL parser.
  It is a check, not a proof. It doesn't list `group_limits` among the tenant tables yet, so the
  statements that touch only that table are reported as binding the tenant without their tenant
  condition being checked; every one of them binds `tenant_id`, and the tenant contract
  (`tenant-contract.ts`, every backend) and `api-tenants.test.ts` check that another tenant's group
  limits behave exactly like ones that don't exist.
- **Concurrency groups are per tenant.** A limit, a job's key and the held-back view belong to the
  token's tenant: the same queue and key in another tenant is another group, with its own limit and
  counts. The group routes take the key as a query parameter, validated like a job's key (a path
  couldn't carry every character a key may have: the server refuses backslashes and `.`/`..`
  segments). The held-back view shows counts of the caller's own waiting jobs only.
- **Quota checks serialize a tenant's writes** on PostgreSQL while a relevant quota is set (per
  tenant; other tenants are unaffected), and read the tenant's row on every job insert.

## Settings that matter in production

| Setting | Recommendation |
| --- | --- |
| `CONVEYOR_INSECURE_DISABLE_AUTH` | never set (it is refused off loopback anyway) |
| `CONVEYOR_HOST`, `CONVEYOR_ALLOWED_HOSTS` | listen where the proxy connects; allow exactly the names clients use |
| `CONVEYOR_CURSOR_SECRET` | set (32+ random characters) when more than one server shares the database |
| `CONVEYOR_WEBHOOK_REQUIRE_HTTPS` | `true` |
| `CONVEYOR_WEBHOOK_ALLOW_PRIVATE` | never set in production |
| `CONVEYOR_AUDIT_RETENTION_MS` | as your retention policy requires (default 90 days) |
| `CONVEYOR_MAX_PAYLOAD_BYTES`, `CONVEYOR_MAX_RESULT_BYTES` | as small as your jobs allow |
| `CONVEYOR_HTTP_*_TIMEOUT_MS`, `CONVEYOR_HTTP_MAX_CONNECTIONS` | the defaults, or tighter |
| `CONVEYOR_DATABASE_STATEMENT_TIMEOUT_MS`, `..._IDLE_IN_TRANSACTION_TIMEOUT_MS` | the defaults (30 s, 60 s) or tighter |

## Deployment checklist

- [ ] TLS in front of the server; the server listens on a private address.
- [ ] `CONVEYOR_ALLOWED_HOSTS` names the hosts clients use; authentication is on.
- [ ] `CONVEYOR_CURSOR_SECRET` set if there is more than one server.
- [ ] `CONVEYOR_WEBHOOK_REQUIRE_HTTPS=true`; `CONVEYOR_WEBHOOK_ALLOW_PRIVATE` unset.
- [ ] System tokens: as few as possible, with an expiry (`--expires-in`), kept like database
      credentials. Tenants get their own admin tokens through them, not the system token itself.
- [ ] Tenant tokens: the smallest scopes that work (`workers` for workers, `metrics` for the
      scraper), with expiries, rotated with a grace period.
- [ ] Quotas set for every tenant you don't fully trust.
- [ ] The database (the SQLite file, or the PostgreSQL schema and its credentials) readable only by
      Conveyor's processes and operators. Exports handled like the database itself.
- [ ] Tenants that run their own handler code use HTTP workers with their own tokens, not
      database access.
- [ ] Audit log retention set to your policy.
- [ ] After upgrading from version 9, see [upgrading.md](upgrading.md).
