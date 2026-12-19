> Current staging and validation status: see STAGING-STATUS.md. Historical test counts below do not describe the current tree.

# Found From Above: owned intake backend v2 (review prototype, revision 4)

Revision 4: live-clock outbox processing (no invocation-captured time;
heartbeat renewals; pre-send lease verification), precise lease semantics
(expiry is not fencing; the epoch is), Resend error-body parsing so the
payload-conflict branch is reachable through the real adapter, accepted
responses without message IDs flagged, a fenced one-time payload freeze
for rows enqueued during provider outages, per-attempt semantics for
not_stored_confirmed (a retry's proven rollback does not settle an earlier
timed-out attempt), payload-aware status confirmation in the fetch flow
and existence-only wording in the native check, explicit trusted origins
(public site plus the Worker origin that serves the no-JS forms), and
windowed reconciliation with persisted cursors and explicit coverage
(incomplete coverage is never reported as healthy). A second revision 4
pass then hardened the pre-send gate (clock re-sampled after every
await, ownership proven by a fenced renewal write), made provider
response reads truly stream-capped, corrected conflict wording in both
staged forms and the native flow (reconciliation first, no assumed
identity for the stored record), made not_stored_confirmed preserve
state across tabs (tab-local counters are never global proof), hardened
parseFormBody (null, unsupported, and failing bodies are controlled
no-store responses), corrected the legacy reconcileScan cost comment,
and added durable provider acceptance observations with explicit
unknown outcomes when persistence itself fails. 100 tests.

Revision 3 closes the outbox horizon hole (durable, fenced, read-back
verified first-attempt timestamps before any send, a 30 minute safety
margin, no sends started near the window's end), freezes the notification
payload at enqueue so configuration changes cannot alter bytes under a
provider key, distinguishes concurrent 409s from payload-conflict 409s,
removes the per-request rate-limit purge for indexed batched cleanup,
implements narrow allowlisted CORS with preflight, preserves uncertainty
on the native 422 and 410 pages, documents the first-commit-wins race in
both form flows, and rebuilds the staged JS recovery around a persisted
payload snapshot with duplicate-tab detection (src/client-recovery.js).
62 tests pass.

Revision 2 responds to a second round of independent review. The material
changes: negative read-backs no longer prove non-storage (see intake.js);
every found row is hash-compared before any receipt is issued; bearer keys
are stored only as hashes and never travel in URLs; recovery is answered
before rate limiting; the outbox distinguishes provider acceptance from
delivery, renews leases per send, and stops at the provider's 24 hour
idempotency window; the scheduler fails closed when provider configuration
is missing; the IP hash secret is validated; no-JS token issuance is
bounded; reconciliation is a bounded scan; the database enforces one
operator notification per receipt with UNIQUE(receipt_id, kind); and copy
no longer promises follow-up anywhere. 46 tests pass; raw output in
TEST-OUTPUT.txt.

Status: PROTOTYPE for independent review. Provisional target is Cloudflare
Workers + D1. That is a design target only, not an account or deployment
decision: no account exists, nothing is deployed, no credentials were created,
no notification has been sent, and the live site and forms are untouched.
v1 remains in `../intake-backend-v1/`; its known defects (in-memory store,
inline notification, content fingerprint history, weak receipt entropy,
unsalted IP hash, ambiguous loss wording) are what v2 was built to answer.

## Field contract: read this first

The live `apply.html` in the repository sends the four pilot services as
DISTINCT checkbox names, each `value="Yes"` when checked and absent when
unchecked: `service_deer_recovery`, `service_pet_search`,
`service_livestock_recovery`, `service_herd_survey`. `part_107` and `insured`
send Yes/No or are absent. Verified 2026-12-19 against the live repository
source via the GitHub connector. The local snapshot in `hidden_files/site/`
is STALE here (it shows a single `services_offered` group); v1 was built from
that snapshot and would have lost every service selection. v2's validation,
parser, worker-served forms, staging forms (rebuilt from the live source),
stored record (each service stored as "Yes" or null, which is lossless for
what the live form can express), and tests all use the live contract.
`test/fields.test.js` covers multiple checked, none checked, invalid values,
repeated names, and both the JS and native flows.

## Architecture

- `src/worker.js`: Worker entry. Bounded body parsing (32 KB cap enforced by
  content-length and while streaming, 64 field cap, repeated names rejected:
  no live field is repeatable), exact origin allowlist, routes for both
  submissions, the no-JS form and token issuing, by-key status, public
  receipt status, operator record view, health, and two separate cron
  triggers (outbox every 2 minutes, reconciliation hourly).
- `src/intake.js`: submission semantics. Receipt only after a confirmed
  durable row. Ambiguous commit handling: read-back by idempotency key
  settles the answer (row found: return its receipt; row confirmed absent:
  `not_stored_confirmed`; read-back fails: `outcome_unknown`, with a by-key
  check offered). No code path claims a submission was lost when its outcome
  is unknown, and the staging form copy matches: network failure shows an
  unknown-outcome panel with a status check and a same-key retry, never
  "nothing was received".
- Idempotency: cryptographic keys only (`crypto.randomUUID`,
  `crypto.getRandomValues`); there is no non-cryptographic fallback, and the
  form disables itself if Web Crypto is unavailable. JS path: one key per
  logical submission, preserved in sessionStorage across timeout and reload
  retries, rotated only after confirmed success or an explicit start-new
  choice on the 409 panel. Same key plus same data returns the original
  receipt; same key plus different data returns 409 and changes nothing; the
  409 panel offers exactly two explicit paths (keep the original, or start a
  new submission with a fresh key) and never silently resubmits.
- No-JS pathway: the static form's noscript directs to a Worker-served form
  (`GET /intake/form/...`) carrying a server issued one-intent token (only
  its hash is stored, 2 hour expiry). The token IS the submission's
  idempotency key, so a native retry, back button resubmission, or double
  post returns the original receipt, and changed details return the 409 page
  with recovery instructions. A native POST without a token is refused with
  directions. There is no per-POST server key invention in v2; that v1
  behavior is removed.
- Receipt IDs: `FFA-YYYYMMDD-` plus 26 Crockford base32 characters from 16
  random bytes (about 130 bits), replacing v1's 40 bit suffix.
- `src/d1-store.js`: the D1 adapter. Submission plus outbox row are written
  in one `db.batch()` transaction. Outbox claiming is a single atomic
  `UPDATE ... RETURNING` that leases a bounded batch (10) and increments
  `lease_epoch`, the fencing token; completion updates must match owner and
  epoch. Expired leases are reclaimable by the same claim predicate.
- `src/outbox-worker.js`: scheduled processing only, never inside a
  submission request. Delivery is at-least-once by design: provider success
  with a failed mark is reported as `mark_failed_will_redeliver`, the lease
  expires, and redelivery carries the same provider idempotency key (the
  outbox ID). Backoff 1 minute to 4 hours, 5 attempts, then `dead`.
- `src/notifier.js`: Resend is the concrete candidate adapter, with its
  assumptions written in the file (Bearer API key, `Idempotency-Key` header
  honored). Unverified: no account exists and nothing has been sent. The
  notification contains the receipt ID, minimal triage fields, and the
  operator access URL; it never contains the full submission.
- Operator access: `GET /operator/receipts/:id` returns the full record and
  requires auth. In this prototype that is a bearer Worker secret compared
  exactly. Production requirement before cutover: Cloudflare Access (or
  equivalent) in front of the route with per-operator identity and access
  logging; the bearer token is not a production answer. Public receipt and
  by-key lookups return status fields only.
- Rate limiting: D1 table, one atomic upsert per check, keyed by an HMAC of
  the source address under a server secret (raw addresses are never stored;
  a test scans every table for the raw test IP). State is shared across
  isolates and bounded by window pruning, not per-process memory. Limiter
  outage fails open for intake and is disclosed here rather than hidden.
- Reconciliation (see `src/reconcile.js`): a bounded aggregate scan, run by
  the Worker's hourly cron; a standalone script (`scripts/reconcile.mjs`,
  demonstrated against a file database) run by the daily ops check as a
  separate process; and on-demand review. Alerts from the cron path go
  through the outbox as `ops_alert` rows to a distinct alert destination
  (env `ALERT_TO`, unset in review). If the Worker dies, path 2 still sees
  the database. If the database is unreachable, path 2 exits with code 2 and
  a loud error to whoever runs it, which is the monitoring-failure signal.
  An external uptime check on `/health` is recommended at deployment and is
  not configured here.

## Privacy, deletion, backups, and copy requirements (no invented periods)

- Retention is NOT decided and no period appears anywhere in v2. No purge
  column, no deletion job.
- Deletion requirement when a deletion is directed: delete the submission
  row and its outbox rows by receipt ID, and record a tombstone containing
  only the receipt ID, the deletion date, and who directed it (no personal
  data in the tombstone).
- Backup restore requirement: D1 point-in-time restore can resurrect
  deleted records. After any restore, the tombstone list must be replayed
  (re-delete every tombstoned receipt ID) before the system reopens, and
  the restore plus replay must be logged. The same applies to form_tokens
  and rate_limits, which restore may also roll back.
- Access: submissions are readable only through the operator route above.
  There is no public listing, search, or export in v2.
- Privacy copy requirements at cutover: the privacy page must replace
  FormSubmit with the actual processors (Cloudflare, the email provider),
  state that a receipt number is issued and what it does and does not mean,
  describe the no-JS form honestly, and state the retention position as
  decided at that time, not before.

## Local validation

Tests run against a real transactional SQLite database through
`src/sqlite-d1.js`, a shim implementing the D1 client surface the adapter
uses (prepare/bind/run/first/all, batch as BEGIN/COMMIT with rollback),
including two connections to one file database for worker races. 27 tests,
all passing; raw output in `TEST-OUTPUT.txt`. What local testing cannot
prove about real D1 and Workers is listed in `LIMITATIONS.md`, as blockers,
not footnotes.
