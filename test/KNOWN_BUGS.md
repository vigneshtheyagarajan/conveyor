# Known bugs (open)

Open bugs found while building the test suite that are deliberately **not fixed** yet. Each one
that can be tested has an `it.fails(...)` test tagged `[KB-n]` and a `BUG(KB-n)` comment.
`it.fails` passes while the bug exists. When someone fixes the bug the test goes red. At that
point change `it.fails` to `it`, keep it as a regression test, and delete the entry here.

IDs are never reused. Fixed bugs are removed from this file (their tests stay, marked
"Regression (was KB-n)"). Find everything with `grep -rn "KB-" test/`.

| ID | Area | Summary | Owner | Test |
| --- | --- | --- | --- | --- |
| KB-30 | Webhooks | On PostgreSQL a new webhook can receive a few events committed just before it was created | event log | none (a race; see below) |
| KB-31 | Event log | An event consumer nobody runs any more (the `metrics` folder after the last `serve` is gone for good; a suspended tenant's webhooks) keeps every later event; only SQL (or resuming the tenant) removes it | event log | none (needs a design decision) |

## Details

**KB-30. A webhook's first events.** A webhook's cursor starts after the last position given
when it is created. On PostgreSQL, events are given positions after commit: `create` first runs a
sequencing round, but events that commit (or are being numbered by another process's round) between
that round and the insert of the cursor get positions after it, and are delivered to the new
webhook although they happened before it existed. The window is a few milliseconds, and the
receiver gets real events, just slightly older ones (of the webhook's own tenant only). A fix would
start the cursor at the highest event *id* committed before the webhook (and skip lower ids later),
or create webhooks under the sequencer's lock.

**KB-31. Abandoned consumers hold the log.** Retention never deletes an event a consumer hasn't
processed, and the log is one for every tenant: the lowest cursor of any consumer holds all of it.
The `metrics` consumer is created by the first `serve`; if a deployment later runs only workers for
good, nothing folds and the log grows without bound (the backlog warning and
`conveyor_event_consumer_backlog_seconds` report it). Likewise the webhooks of a *suspended*
tenant are not fanned out to (a suspended tenant's rows are left alone by every sweep), so their
cursors stand still until the tenant is active again or the webhook is deleted. The only remedy for
the first is SQL: `DELETE FROM event_consumers WHERE tenant_id = '' AND name = 'metrics'`
(docs/operations.md). An API or CLI command to drop a consumer, or a maximum backlog after which a
consumer is dropped with a warning, would fix it.
