// Notification outbox processor v2 (revision 4). Runs only from the
// scheduled entry point, never inside a submission request.
//
// LIVE CLOCK DISCIPLINE: every decision in the per-row loop reads a live
// clock (default: the real system clock at the moment of the read). No
// timestamp captured at invocation is reused across rows, because a slow
// send or a slow database call on an earlier row must not let a later row
// act on stale time. Immediately before each external send the worker
// re-reads the clock, re-checks the provider horizon cutoff, and reads the
// row back to verify its fenced lease is still its own with enough time
// remaining to complete the send; anything else is a skip, not a send.
// Fencing bounds the damage of a lost lease; it does not cancel a request
// already in flight, and neither does the local send timeout (a
// Promise.race abandons the wait, not the fetch). That residual ambiguity
// is exactly what the conservative horizon (24 hour window minus a 30
// minute safety margin) and the shared idempotency key exist to absorb.
//
// FIRST ATTEMPT DISCIPLINE: first_attempt_at is established durably,
// fenced, and read-back verified before any send, and never moves. See
// revision history in README; the rules from revision 3 stand.
//
// FROZEN PAYLOAD DISCIPLINE: the notification email is frozen into the
// outbox payload at enqueue when configuration exists. Rows enqueued while
// configuration was missing carry no email. Once approved configuration is
// available, a worker may freeze the payload exactly once: a fenced,
// atomic update that only applies while the row is still claimed by that
// worker AND no first attempt has been made. After any attempt the payload
// is immutable; a row that somehow attempted without a frozen payload is
// escalated for manual reconciliation, never silently repaired. If no
// configuration is available at processing time either, the row stays
// pending with last_error 'payload_unfrozen' and reconciliation flags it.
//
// LEASE SEMANTICS, stated precisely: the write-back fences
// (renewLease, establishFirstAttempt, markAccepted, markFailed) match on
// claimed status, owner, and lease_epoch only. Lease EXPIRY alone is not
// fencing: an expired-but-not-yet-reclaimed owner can still renew or mark,
// because expiry only makes the row ELIGIBLE for reclaim; the epoch bump
// on reclaim is what actually fences the old owner out. Reclaim versus
// renewal or mark serializes on the row, so exactly one of them wins. Two
// consequences are accepted and handled, not hidden: (1) no send ever
// BEGINS on a stale or expired lease, because the pre-send check requires
// verified ownership with at least the send timeout plus a buffer
// remaining, renewing first when ownership is intact; (2) a provider
// request already in flight when a lease is lost can overlap a later
// attempt, and a provider response that lands after nominal expiry but
// before any reclaim is a genuine acceptance and is recorded as such.
// Acceptance evidence is handled explicitly (see the accepted branch):
// an observed acceptance is written to the append-only observations
// table before the row mark is attempted. If the mark then fails or is
// fenced out, the outcome is accepted_observed_unmarked and a later claim
// marks from the observation without resending. If the observation write
// ALSO fails, the outcome is accepted_unrecorded_unknown: the acceptance
// is known only to that transient result, reconciliation cannot see it,
// and the row is released for a resend under the same idempotency key
// inside the horizon, with provider deduplication as the guard. A failed
// observation READ fails closed (observation_read_failed_deferred): no
// send proceeds on an evidence check that did not happen. Nothing here
// is exactly-once; the guarantee is at-least-once with provider-side
// deduplication inside the horizon.
//
// Provider 409s are distinguished by the adapter's parsed code:
// in-flight (retryable), payload conflict (escalate, never retry), and
// unknown 409 (escalate conservatively, never guess).

export const MAX_ATTEMPTS = 5;
export const BATCH_LIMIT = 10;
export const LEASE_MS = 60_000;
export const PROVIDER_WINDOW_MS = 24 * 60 * 60 * 1000;
export const SAFETY_MARGIN_MS = 30 * 60 * 1000;
export const SEND_TIMEOUT_MS = 10_000;
const BACKOFF_MS = [60_000, 5 * 60_000, 15 * 60_000, 60 * 60_000, 4 * 60 * 60_000];

function withTimeout(promise, ms) {
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => { const e = new Error("notify_timeout"); e.code = "notify_timeout"; reject(e); }, ms);
  });
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer));
}

export async function processOutbox({ store, notifier, workerId, leaseMs = LEASE_MS, batchLimit = BATCH_LIMIT, sendTimeoutMs = SEND_TIMEOUT_MS, nowFn = null, now = null, freezeConfig = null, buildEmail = null, hashEmail = null }) {
  // Live clock by default. `now` (a Date or a function) is accepted for
  // compatibility with older callers and tests; production wiring passes
  // neither, so every decision reads the current time.
  if (!nowFn) nowFn = typeof now === "function" ? now : now ? () => now : () => new Date();
  const claimNow = nowFn();
  const leaseExpires = new Date(claimNow.getTime() + leaseMs).toISOString();
  const claimed = await store.claimOutbox({ workerId, nowIso: claimNow.toISOString(), leaseExpiresIso: leaseExpires, limit: batchLimit });
  const results = [];
  for (let idx = 0; idx < claimed.length; idx++) {
    const claimedRow = claimed[idx];
    let row = claimedRow;
    // Heartbeat: extend later rows' leases while this row is worked, so a
    // slow send does not silently expire ownership of rows still waiting.
    // Best effort; each row's own fenced checks still decide its send.
    for (let j = idx + 1; j < claimed.length; j++) {
      const later = claimed[j];
      try { await store.renewLease(later.outbox_id, workerId, later.lease_epoch, new Date(nowFn().getTime() + leaseMs).toISOString()); } catch {}
    }
    const fail = async (opts) => {
      try { return await store.markFailed(row.outbox_id, workerId, row.lease_epoch, opts); } catch { return false; }
    };

    // Fenced lease renewal, timed on a live read.
    {
      const t = nowFn();
      let renewed = false;
      try { renewed = await store.renewLease(row.outbox_id, workerId, row.lease_epoch, new Date(t.getTime() + leaseMs).toISOString()); }
      catch { renewed = false; }
      if (!renewed) { results.push({ receipt_id: row.receipt_id, outcome: "skipped_lease_lost" }); continue; }
    }

    // Durable acceptance evidence beats resending: if any worker already
    // observed the provider accept this row (its own mark may have been
    // fenced out or lost), record that acceptance under the CURRENT claim
    // instead of sending again. This check precedes the horizon logic on
    // purpose: marking from an observation is not a new send, so the
    // dedupe horizon does not apply to it, and a row with an observation
    // must never be blindly resent past the horizon either.
    let correlation = null;
    try { correlation = await store.correlateObservation(row.outbox_id); } catch { correlation = null; }
    if (correlation === null) {
      // FAIL CLOSED: a failed observation read cannot establish that no
      // acceptance evidence exists. Sending anyway could duplicate a
      // send the provider already accepted, with only the idempotency
      // key and horizon as a second guard. Defer the row, surface the
      // failure, and let a later run with a working read decide. No
      // claim in this file that a resend "checked the evidence" applies
      // to a run where this read failed.
      const marked = await fail({ attempts: row.attempts, nextAttemptAt: new Date(nowFn().getTime() + 5 * 60_000).toISOString(), dead: false, error: "observation_read_failed", releaseToPending: true });
      results.push({ receipt_id: row.receipt_id, outcome: "observation_read_failed_deferred", fenced: marked });
      continue;
    }
    if (correlation.action === "escalate") {
      const marked = await fail({ attempts: row.attempts, nextAttemptAt: nowFn().toISOString(), dead: true, error: correlation.reason });
      results.push({ receipt_id: row.receipt_id, outcome: "competing_observations_escalated", reason: correlation.reason, fenced: marked });
      continue;
    }
    if (correlation.action === "mark") {
      let marked = false;
      try { marked = await store.markAccepted(row.outbox_id, workerId, row.lease_epoch, nowFn().toISOString(), correlation.providerMessageId); } catch { marked = false; }
      results.push({ receipt_id: row.receipt_id, outcome: marked ? "accepted_from_observation" : "observation_mark_failed", provider_message_id: correlation.providerMessageId });
      continue;
    }

    // Frozen payload resolution, before any attempt exists.
    if (!row.payload?.email) {
      if (row.first_attempt_at) {
        const marked = await fail({ attempts: row.attempts, nextAttemptAt: nowFn().toISOString(), dead: true, error: "payload_missing_after_first_attempt" });
        results.push({ receipt_id: row.receipt_id, outcome: "payload_missing_escalated", fenced: marked });
        continue;
      }
      if (!freezeConfig || !buildEmail || !hashEmail) {
        const marked = await fail({ attempts: row.attempts, nextAttemptAt: new Date(nowFn().getTime() + 5 * 60_000).toISOString(), dead: false, error: "payload_unfrozen", releaseToPending: true });
        results.push({ receipt_id: row.receipt_id, outcome: "payload_unfrozen_no_config", fenced: marked });
        continue;
      }
      let frozenRow = null;
      try {
        const email = buildEmail(row.payload, freezeConfig);
        const emailHash = await hashEmail(email);
        const changed = await store.freezePayload(row.outbox_id, workerId, row.lease_epoch, email, emailHash);
        if (changed) frozenRow = await store.getOutboxById(row.outbox_id);
        else frozenRow = await store.getOutboxById(row.outbox_id); // a competitor may have frozen it
      } catch { frozenRow = null; }
      if (!frozenRow?.payload?.email || frozenRow.status !== "claimed" || frozenRow.lease_owner !== workerId || frozenRow.lease_epoch !== row.lease_epoch) {
        // If the read-back shows a frozen payload owned by someone else, the
        // row is theirs now; if it shows ours, proceed with the stored row.
        if (frozenRow?.payload?.email && frozenRow.lease_owner !== workerId) {
          results.push({ receipt_id: row.receipt_id, outcome: "skipped_lease_lost" });
          continue;
        }
        results.push({ receipt_id: row.receipt_id, outcome: "payload_freeze_unresolved" });
        continue;
      }
      row = frozenRow;
    }

    // Durable, fenced, verified first-attempt timestamp.
    let firstAttemptIso = row.first_attempt_at ?? null;
    if (!firstAttemptIso) {
      let verified = null;
      try {
        const established = await store.establishFirstAttempt(row.outbox_id, workerId, row.lease_epoch, nowFn().toISOString());
        if (established) verified = await store.getOutboxById(row.outbox_id);
      } catch { verified = null; }
      if (!verified?.first_attempt_at || verified.status !== "claimed" || verified.lease_owner !== workerId || verified.lease_epoch !== row.lease_epoch) {
        results.push({ receipt_id: row.receipt_id, outcome: "first_attempt_unresolved" });
        continue;
      }
      firstAttemptIso = verified.first_attempt_at;
      row = verified;
    }

    // Horizon check on a live read.
    const cutoff = new Date(firstAttemptIso).getTime() + PROVIDER_WINDOW_MS - SAFETY_MARGIN_MS;
    if (nowFn().getTime() >= cutoff) {
      const marked = await fail({ attempts: row.attempts, nextAttemptAt: nowFn().toISOString(), dead: true, error: "provider_idempotency_window_expired" });
      results.push({ receipt_id: row.receipt_id, outcome: "provider_window_expired_escalated", fenced: marked });
      continue;
    }

    // Final pre-send gate. Every value used here is sampled AFTER the
    // last awaited operation it depends on; nothing sampled before an
    // await is trusted afterward, because a delayed read or renewal can
    // cross the cutoff or the lease expiry while it is in flight.
    //
    // The ownership proof is a fenced WRITE (renewLease), not the earlier
    // read-back: a read can return a snapshot taken before a reclaim, but
    // the renewal is serialized on the row, so its success proves
    // ownership at the moment it lands, and its failure proves the epoch
    // moved. The new expiry is computed from a sample taken before the
    // renewal call, then the clock is sampled AGAIN after the renewal
    // returns, and both the horizon and the remaining lease are checked
    // against that post-renewal time before the send may start.
    //
    // THE UNAVOIDABLE GAP: between the final check below and the provider
    // receiving the request, time still passes and a reclaim can still
    // happen. No check can close that gap, and neither the lease nor the
    // local timeout can cancel a request already in flight. The design
    // absorbs the gap rather than denying it: the gate requires the
    // cutoff and the lease to still be comfortably ahead (send timeout
    // plus buffer) at the last measurable instant, and the shared
    // idempotency key plus the 30 minute horizon margin bound what an
    // overlap can do. This is at-least-once, never exactly-once.
    {
      let current = null;
      try { current = await store.getOutboxById(row.outbox_id); } catch { current = null; }
      if (!current || current.status !== "claimed" || current.lease_owner !== workerId || current.lease_epoch !== row.lease_epoch) {
        results.push({ receipt_id: row.receipt_id, outcome: "skipped_lease_lost" });
        continue;
      }
      const gateStart = nowFn();
      if (gateStart.getTime() >= cutoff) {
        const marked = await fail({ attempts: row.attempts, nextAttemptAt: gateStart.toISOString(), dead: true, error: "provider_idempotency_window_expired" });
        results.push({ receipt_id: row.receipt_id, outcome: "provider_window_expired_escalated", fenced: marked });
        continue;
      }
      const gateExpiryMs = gateStart.getTime() + Math.max(leaseMs, sendTimeoutMs + 10000);
      let renewed = false;
      try { renewed = await store.renewLease(row.outbox_id, workerId, row.lease_epoch, new Date(gateExpiryMs).toISOString()); } catch { renewed = false; }
      if (!renewed) { results.push({ receipt_id: row.receipt_id, outcome: "skipped_lease_lost" }); continue; }
      const after = nowFn();
      if (after.getTime() >= cutoff) {
        const marked = await fail({ attempts: row.attempts, nextAttemptAt: after.toISOString(), dead: true, error: "provider_idempotency_window_expired" });
        results.push({ receipt_id: row.receipt_id, outcome: "provider_window_expired_escalated", fenced: marked });
        continue;
      }
      if (gateExpiryMs - after.getTime() < sendTimeoutMs + 5000) {
        // The renewal itself consumed so much time that the fresh lease
        // no longer covers the send window. Do not send on it.
        results.push({ receipt_id: row.receipt_id, outcome: "skipped_lease_lost" });
        continue;
      }
    }

    let accepted = null;
    let notifyError = null;
    const obsKey = `${row.outbox_id}:${globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random()}`}`;
    const rawNotify = notifier.notify(row.payload, { idempotencyKey: row.outbox_id });
    rawNotify.catch(() => {}); // the race below handles the outcome; never leave a rejection unattached
    // A success that lands AFTER the local timeout is still evidence. The
    // continuation records it durably if this process is still alive to
    // see it. If the runtime terminates the isolate first, the success is
    // simply never observed: that is a hard limit of the timeout design,
    // not a case this code can promise to cover (see LIMITATIONS.md).
    rawNotify.then(async (late) => {
      if (late?.accepted) {
        try { await store.recordObservation({ outboxId: row.outbox_id, receiptId: row.receipt_id, providerMessageId: late.providerMessageId ?? null, workerId, epoch: row.lease_epoch, atIso: nowFn().toISOString(), obsKey }); } catch {}
      }
    }, () => {});
    try {
      accepted = await withTimeout(rawNotify, sendTimeoutMs);
    } catch (err) { notifyError = err; }

    if (!notifyError) {
      // Preserve the acceptance observation FIRST (append-only evidence,
      // unfenced), then try to mark the row. The three outcomes are kept
      // distinct because they mean different things to whoever reads
      // them: accepted (row marked), accepted_observed_unmarked (the
      // acceptance is durable evidence and a later claim will mark from
      // it, no resend needed), accepted_unrecorded_unknown (persistence
      // itself failed; the acceptance is known only to this transient
      // result, and reconciliation cannot see it: treat as UNKNOWN, not
      // as "will redeliver").
      let observed = false;
      try {
        await store.recordObservation({ outboxId: row.outbox_id, receiptId: row.receipt_id, providerMessageId: accepted?.providerMessageId ?? null, workerId, epoch: row.lease_epoch, atIso: nowFn().toISOString(), obsKey });
        // INSERT OR IGNORE reports no change when the observation already
        // exists (the late-success continuation may have recorded it
        // first), so existence, not the change count, is the evidence.
        const existing = await store.getObservations(row.outbox_id);
        observed = existing.some(o => o.obs_key === obsKey);
      } catch { observed = false; }
      let marked = false;
      try { marked = await store.markAccepted(row.outbox_id, workerId, row.lease_epoch, nowFn().toISOString(), accepted?.providerMessageId ?? null); }
      catch { marked = false; }
      if (marked) {
        results.push({ receipt_id: row.receipt_id, outcome: "accepted", provider_message_id: accepted?.providerMessageId ?? null, provider_id_missing: accepted?.providerIdMissing === true });
      } else if (observed) {
        // Release the claim so the next worker can promptly mark from the
        // observation instead of waiting out the gate-extended lease.
        await fail({ attempts: row.attempts, nextAttemptAt: nowFn().toISOString(), dead: false, error: "mark_failed_observed", releaseToPending: true });
        results.push({ receipt_id: row.receipt_id, outcome: "accepted_observed_unmarked", provider_message_id: accepted?.providerMessageId ?? null, provider_id_missing: accepted?.providerIdMissing === true });
      } else {
        await fail({ attempts: row.attempts, nextAttemptAt: nowFn().toISOString(), dead: false, error: "accepted_unrecorded", releaseToPending: true });
        results.push({ receipt_id: row.receipt_id, outcome: "accepted_unrecorded_unknown", provider_message_id: accepted?.providerMessageId ?? null, provider_id_missing: accepted?.providerIdMissing === true });
      }
      continue;
    }

    if (notifyError?.code === "provider_not_configured" || notifyError?.message === "provider_not_configured") {
      const marked = await fail({ attempts: row.attempts, nextAttemptAt: new Date(nowFn().getTime() + 5 * 60_000).toISOString(), dead: false, error: "provider_not_configured", releaseToPending: true });
      results.push({ receipt_id: row.receipt_id, outcome: "provider_not_configured", fenced: marked });
      continue;
    }

    if (notifyError?.code === "provider_idempotency_payload_conflict" || notifyError?.code === "provider_409_unknown") {
      const error = notifyError.code;
      const marked = await fail({ attempts: row.attempts + 1, nextAttemptAt: nowFn().toISOString(), dead: true, error });
      results.push({ receipt_id: row.receipt_id, outcome: error === "provider_idempotency_payload_conflict" ? "provider_payload_conflict_escalated" : "provider_409_unknown_escalated", fenced: marked });
      continue;
    }

    const attempts = row.attempts + 1;
    const dead = attempts >= MAX_ATTEMPTS;
    const next = new Date(nowFn().getTime() + (BACKOFF_MS[Math.min(attempts - 1, BACKOFF_MS.length - 1)] ?? 0)).toISOString();
    const marked = await fail({ attempts, nextAttemptAt: next, dead, error: notifyError?.code === "provider_409_in_flight" || notifyError?.status === 409 ? "provider_409_in_flight" : String(notifyError?.message ?? "notify_failed") });
    results.push({ receipt_id: row.receipt_id, outcome: dead ? "dead" : "retry", attempts, fenced: marked, retryable409: notifyError?.status === 409 });
  }
  return { claimed: claimed.length, results };
}
