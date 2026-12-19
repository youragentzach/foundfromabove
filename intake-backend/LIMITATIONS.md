# v2 limitations and blockers, stated plainly

## Cannot be validated locally (platform behavior, not code)

1. **D1 batch atomicity.** The adapter relies on `db.batch()` committing the
   submission and outbox inserts atomically. Locally the shim implements
   batch as an explicit transaction and the rollback test passes against
   SQLite. D1's own batch semantics under failure are a Cloudflare platform
   claim that cannot be proven without an account. BLOCKER for production
   confidence: verify on a real D1 database with a forced mid-batch failure
   during staging.
2. **D1 `UPDATE ... RETURNING` and claim behavior under real concurrency.**
   SQLite supports the syntax and the local multi-connection tests pass.
   D1 is SQLite based but served and serialized by Cloudflare; claim
   behavior when two cron invocations overlap in production cannot be
   reproduced locally. The fencing design bounds the damage if a claim ever
   double fires (stale marks are rejected), but the claim's atomicity on D1
   itself is unverified.
3. **Workers cron reliability and overlap.** Trigger timing, missed runs,
   and concurrent scheduled invocations are platform behavior. The design
   tolerates overlap (leases and fencing) and missed runs (the next run
   claims what is due), but no local test proves Cloudflare's delivery.
4. **Resend idempotency.** The adapter sends an `Idempotency-Key` header per
   Resend's documented API shape. No account exists, nothing has been sent,
   and the header's dedupe behavior is unverified against the real service.
   If it is not honored, at-least-once redelivery can produce duplicate
   operator emails; the receipt ID in every notification makes duplicates
   identifiable as the same event.
5. **No Workers runtime locally.** Wrangler and Miniflare are not installed
   and installs are out of scope. The Worker code is exercised through
   Node 24's built in fetch Request/Response implementation by calling the
   exported handlers directly. Differences in the real Workers runtime
   (for example `cf-connecting-ip` presence, body streaming behavior, cron
   event shape) are untested.
6. **Production operator auth.** The bearer token comparison is a prototype
   stand-in. Cloudflare Access configuration, identity, and access logging
   require an account and are a cutover blocker, not a detail.
7. **Independent production reconciliation.** `scripts/reconcile.mjs` is
   proven against a local file database. Running it against production D1
   from the ops environment needs a D1 read path (API token or a bound
   service), which is a credential that does not exist. BLOCKER: decide and
   create that read path at deployment, or accept the Worker cron as the
   only reconciliation path, which weakens the independence claim.
8. **Token table growth.** Form tokens are stored hashed with a 2 hour
   expiry but no cleanup job exists in v2 (retention is undecided, and a
   cleanup is a deletion). Expired token rows accumulate until a cleanup
   rule is decided. Bounded by form page views, disclosed, not solved.

## Known design tradeoffs, chosen openly

- Rate limiter outage fails open: intake keeps working if the rate_limits
  table errors. The alternative (fail closed) lets a limiter fault take
  down lead capture, which is the failure this whole project exists to end.
- By-key status lookup treats the idempotency key as a bearer credential:
  whoever holds the key can learn that a submission exists and its receipt
  ID, nothing more. Keys are UUIDs generated client side and never logged
  by this code.
- The no-JS token is valid for 2 hours and one intent. A user who opens the
  form, waits past expiry, and submits gets an explicit expired error with
  a path to a fresh form, not a silent new key.

## Revision 2 additions: explicit blockers, not claims

9. **No authenticated delivery events.** The outbox records provider
   ACCEPTANCE with the provider message ID. Delivery, bounce, and complaint
   truth requires Resend webhooks with signature verification, which are
   not implemented and cannot be without an account. Any surface that says
   "delivered" for a notification is wrong until that exists.
10. **No independent dead-man monitoring.** Reconciliation detects problems
    only when run. No verified external monitor watches the Worker, the
    crons, or this reconciliation, and no independent alerting channel is
    configured. The on-demand script is a check, not a monitor. Production
    requires an external heartbeat monitor (its own account and channel)
    that alerts when expected runs do not happen.
11. **No real-platform testing.** True multi-worker D1 concurrency, cron
    overlap, batch atomicity, and provider behavior under the 24 hour
    idempotency window and concurrent 409s are modeled locally and remain
    unverified against Cloudflare and Resend. The local race test is
    labeled for what it is: sequential claims from two connections.
12. **Browser-level no-JS verification.** No browser binary is available in
    this environment and installs are out of scope, so the staged pages'
    no-JS routing (noscript CSS hides the JS form, routing block precedes
    it) is verified structurally and the native flows are verified at the
    protocol level. An actual browser pass with JavaScript disabled is a
    staging step, not a completed one.

## Revision 3 additions

13. **Quota and edge abuse control are not solved here.** The D1 rate
    limiter is a per-address, per-window counter. It cannot stop many
    distinct addresses in one window or a distributed flood, and calling it
    bounded refers only to its storage and cleanup (indexed, batched,
    scheduled), not to abuse resistance. Real edge control is a platform
    feature (Cloudflare rate limiting rules or WAF) that requires the
    account: BLOCKER for production, not a code detail.
14. **CORS is implemented but not browser-verified.** Preflight and response
    headers are covered by Fetch-level tests against the handler. No
    browser binary exists in this environment, so an actual cross-origin
    browser submission, including preflight behavior in Safari and Chrome
    and bfcache/back-forward restoration of the staged forms' recovery
    state, remains a staging verification step.
15. **A local timeout does not cancel a provider request.** The outbox
    worker's send timeout bounds its own waiting, not the provider's
    processing. A timed-out send may still be accepted, which is why the
    window discipline is conservative and retries reuse the frozen payload
    and key. There is no way in this design to recall an in-flight send.

## Revision 4 additions

16. Lease expiry is not fencing. Write-backs match on claimed status,
    owner, and lease_epoch only; an expired-but-unreclaimed owner can
    renew or mark, and only an actual reclaim (epoch bump) fences it out.
    A provider request already in flight when a lease is lost can overlap
    a later attempt. The mitigations are pre-send ownership verification
    (no send begins on a stale or expired lease), the shared idempotency
    key, and the conservative horizon. This is at-least-once, never
    exactly-once. Real D1 concurrency behavior remains unproven locally
    (see item 2).
17. Reconciliation coverage lag. The scheduled check examines one bounded
    window per run and persists its cursors; full coverage of large
    tables takes multiple runs, and a report with coverage.complete =
    false is not a healthy result. Rows inserted or mutated BEHIND the
    cursor wait for the next pass; that lag is inherent to the design and
    is reported via coverage, not hidden. The legacy whole-table scan's
    cost grows with table size and is retained for small one-off checks
    only; its source comment no longer calls it bounded. Local query
    plans for the window queries are rowid-ordered scans (checked in
    tests), but actual D1 query plans and rows-read billing are
    UNVERIFIED on the real platform and must be checked before cutover:
    returned-row counts are not evidence of rows examined. This check is
    not an independent dead-man monitor or alert (see item 10).
18. The payload freeze uses SQLite/D1 JSON functions (json_set,
    json_extract) on payload_json. These work in the local SQLite shim;
    D1's JSON1 support is assumed, not verified on the platform.
19. The manual-reconciliation address named in the unknown-outcome copy
    (hello@foundfromabove.com) needs an operational delivery test before
    cutover (see CUTOVER.md); historical forwarding evidence is not a
    cutover verification.
20. Acceptance observations reduce, but do not eliminate, lost-acceptance
    risk. The observation write and the row mark are separate operations:
    a process crash or database outage between the provider's acceptance
    and both writes still loses the acceptance entirely (surfaced in the
    transient result as accepted_unrecorded_unknown, invisible to
    reconciliation). A provider success that lands after the local send
    timeout is observed only if the runtime keeps the isolate alive long
    enough for the continuation to run; runtime termination loses it.
    Independent alerting and reconciliation, and real-platform
    validation of these orderings, remain blockers (items 2 and 10).
21. The check-to-send gap is irreducible. The final pre-send gate
    re-samples the clock after every awaited operation and proves
    ownership with a fenced renewal write, but between that gate and the
    provider receiving the request, time passes and a reclaim can occur.
    The idempotency key and the horizon safety margin are the mitigation;
    nothing in this design cancels an in-flight request.
