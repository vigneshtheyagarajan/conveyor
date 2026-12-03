# Known bugs (open)

Open bugs found while building the test suite that are deliberately **not fixed** yet. Each one
that can be tested has an `it.fails(...)` test tagged `[KB-n]` and a `BUG(KB-n)` comment.
`it.fails` passes while the bug exists. When someone fixes the bug the test goes red. At that
point change `it.fails` to `it`, keep it as a regression test, and delete the entry here.

IDs are never reused. Fixed bugs are removed from this file (their tests stay, marked
"Regression (was KB-n)"). Find everything with `grep -rn "KB-" test/`.

| ID | Area | Summary | Owner | Test |
| --- | --- | --- | --- | --- |
| KB-2 | API auth | Revoking every token turns authentication off | security work | `test/unit/auth.test.ts` |
| KB-9 | Webhooks | `verify()` compares signatures with `===`, not in constant time | security work | none (see below) |
| KB-24 | API auth | Right after the first token is created through the API, auth stays off for up to 2s | security work | `test/integration/api-auth.test.ts` |
| KB-30 | Webhooks | On PostgreSQL a new webhook can receive a few events committed just before it was created | event log | none (a race; see below) |
| KB-31 | Event log | An event consumer nobody runs any more (the `metrics` folder after the last `serve` is gone for good) keeps every later event; only SQL removes it | event log | none (needs a design decision) |

## Details

**KB-2. Auth switches off after every token is revoked.** `tokensExist()` only enforces auth
while an unrevoked token exists. The server process remembers a positive answer, but after a
restart (or in a process that has not seen a token yet) revoking the last token, for example
after a leak, leaves every endpoint open, including `POST /v1/tokens`.

**KB-9. Non-constant-time signature check.** `verify()` should use `crypto.timingSafeEqual`
on equal-length buffers. Not unit-tested: a timing difference isn't something a unit test can
reliably observe.

**KB-24. First token through the API.** `tokensExist()` caches "no tokens" for 2 seconds, and
`POST /v1/tokens` doesn't clear that cache. So for up to 2 seconds after the first token is
created, every endpoint, including token creation, still answers without authentication.

**KB-30. A webhook's first events.** A webhook's cursor starts after the last position given
when it is created. On PostgreSQL, events are given positions after commit: `create` first runs a
sequencing round, but events that commit (or are being numbered by another process's round) between
that round and the insert of the cursor get positions after it, and are delivered to the new
webhook although they happened before it existed. The window is a few milliseconds, and the
receiver gets real events, just slightly older ones. A fix would start the cursor at the highest
event *id* committed before the webhook (and skip lower ids later), or create webhooks under the
sequencer's lock.

**KB-31. Abandoned consumers hold the log.** Retention never deletes an event a consumer hasn't
processed. The `metrics` consumer is created by the first `serve`; if a deployment later runs only
workers for good, nothing folds and the log grows without bound (the backlog warning and
`conveyor_event_consumer_backlog_seconds` report it). The only remedy today is SQL:
`DELETE FROM event_consumers WHERE name = 'metrics'` (docs/operations.md). An API or CLI command to
drop a consumer, or a maximum backlog after which a consumer is dropped with a warning, would fix it.
