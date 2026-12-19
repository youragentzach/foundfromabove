# Monitor contract (design only, not deployed)

Problem: the intake worker's hourly handler returns one reconciliation
window's findings to nobody, and nothing notices if its scheduler stops.

Contract, implemented and locally tested in `src/monitor.js`:

- The intake worker writes four things to the shared state table:
  `hb_outbox` (after each outbox run), `hb_reconcile_pass` (only when a
  full reconciliation pass completes), `coverage` (completeness and
  scan time, every window), and `findings_summary` (problem type counts
  accumulated across the WHOLE pass, written on completion; a single
  window's findings never stand in for the pass).
- A monitor evaluates: missed heartbeats (outbox older than 30 minutes,
  reconcile pass older than 3 hours, both configurable), stale
  incomplete coverage, and serious reconciliation findings (dead rows,
  competing or overflowed observations, unresolved NULL observations,
  unmarked acceptances, missing outbox rows, stuck claims).
- Alerts are bounded and PII-free: kinds, components, counts, ages. No
  receipt IDs, emails, or submission content.
- Delivery semantics are write-ahead and at-least-once: the merged
  pending set is persisted BEFORE any send is attempted, and if that
  write fails nothing is sent. Alerts that fail delivery stay in the
  persisted pending set (bounded at 10) and are retried on later runs
  even if the producing finding no longer appears in the input.
  Overflow past the bound is explicit: the oldest entries are replaced
  by an `alert_overflow` marker carrying the dropped count, never
  silently sliced. Because the post-send state write can itself fail
  after a delivery (or a sink can deliver and lose its
  acknowledgement), an alert may be delivered more than once; the
  contract claims at-least-once, never exactly-once. An unchanged set
  (same types AND counts) is suppressed for a 6-hour cooldown; a
  changed set alerts immediately; clearing conditions emit one
  recovery notice, after any pending alert has actually delivered.
- The reconcile handoff into this state is atomic: cursor advance,
  coverage, accumulated pass findings, and (on completion) the summary,
  heartbeat, and accumulator reset are written in a single batch
  (`D1Store.persistReconcileWindow`). A failure leaves the cursors
  unmoved so the window is redone exactly once; overlapping runs merge
  from the same base and are idempotent.

Independence, and what is NOT claimed:

- The monitor is designed as a separate Worker with its own cron
  trigger and its own sink credentials, reading the state table and
  never writing intake state. Only then is its scheduler independent
  of the intake worker's.
- A monitor cannot detect its own scheduler stopping. That residual
  needs an external dead-man check (a platform health ping or a
  third-party uptime service expecting the monitor's heartbeat), which
  is a separate configuration step.
- None of this is deployed or configured. No sink exists, no second
  Worker exists, no delivery has occurred or been tested on a real
  platform. The local tests use a fake clock, in-memory state, and a
  synthetic sink, and prove only the contract logic in
  `src/monitor.js` (`test/revision12.test.js`).
