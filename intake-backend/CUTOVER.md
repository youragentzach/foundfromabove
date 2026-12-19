# Cutover and rollback checklist (for a future approved deployment)

Nothing here has been done. Every step needs its own approval at the time.

## Before cutover

1. Account and project created by Zach (Cloudflare), D1 database created,
   `database_id` filled into wrangler config from the real value.
2. Secrets set by the account owner via `wrangler secret put`:
   IP_HASH_SECRET, OPERATOR_TOKEN (interim), RESEND_API_KEY. NOTIFY_FROM,
   NOTIFY_TO, ALERT_TO confirmed as real addresses.
3. Verify the LIMITATIONS.md blockers on staging: forced mid-batch failure
   on real D1, overlapping cron invocations, a real Resend send with a
   repeated idempotency key, Cloudflare Access in front of /operator/*.
4. Decide the production reconciliation read path (LIMITATIONS item 7) and
   retention. Neither is assumed by the code.
5. Migrations applied to staging D1; the full test matrix run against
   staging with synthetic data: both forms, JS and no-JS, double submit,
   edited-after-timeout 409 flow, storage failure, notification failure,
   lease expiry, after hours.
6. Privacy page updated per README requirements in the same change.
7. Lead watch decision: it currently polls Gmail every 2 minutes, 5 AM to
   11 PM ET. With v2 live it should poll the submissions table (or the
   by-key/receipt endpoints) instead. Changing that hook is its own step.

## Cutover (single change, reversible)

8. Point the two live form actions at the Worker endpoints and ship the v2
   form scripts, in one commit. Keep the FormSubmit action URLs in the
   commit message for instant reference.
9. Immediately run one marked synthetic submission per form and confirm:
   receipt returned, row in D1, outbox delivered, operator notification
   received, lead watch sees it.
10. Watch reconciliation output for the first 24 hours (hourly cron plus
    one manual run of the independent path).

## Rollback

11. Revert the form action commit: the live forms POST to FormSubmit again
    within one GitHub Pages deploy. No data migration is needed to roll
    back; submissions captured in D1 during the window remain readable
    through the operator route and must be worked from the lead tracker.
12. Do not delete the D1 database or the Worker on rollback. Freeze them
    read only until every receipt issued during the window is reconciled
    against the tracker.
13. If rollback happens because of lost or ambiguous submissions, the
    by-key lookup and the reconciliation report are the recovery tools:
    every issued receipt is either in D1 or provably absent from it.

## Copy review (required in the same change)

- Privacy page: replace the FormSubmit processor reference with the actual
  processors (Cloudflare for intake storage, the email provider for the
  operator notification), and state what the receipt does and does not mean.
- Terms and privacy links must appear on every form surface, including the
  Worker-served no-JS forms (they do in v2, as absolute links to the main
  site), and the submission fine print on each surface must describe the
  real flow: stored in the intake system, notification sent from the stored
  record, receipt confirms storage only, no callback promise.
- The live request form's fine print says "We will call or email you back to
  confirm." Whether that commitment stays is Zach's call at cutover; v2 does
  not silently carry it into new surfaces, and does not remove it from the
  live page either.
- Retention wording: state only what has been decided at that time. v2
  assumes no period anywhere.
- Manual reconciliation address: the unknown-outcome copy directs people to
  hello@foundfromabove.com. Before cutover, verify operationally that this
  address delivers to the monitored mailbox and is answered within the
  stated watch hours: send a marked test message from an outside account
  and confirm arrival and handling. Historical evidence (Porkbun forwarding
  to the monitored mailbox, and a December 2026 sender reaching Zach through
  it) is supportive but is not a cutover verification.
