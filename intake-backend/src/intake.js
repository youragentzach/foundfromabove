import { VALIDATORS } from "./validation.js";
import { newReceiptId, isUuid, ipHmac, dataHash, sha256Hex } from "./ids.js";
import { buildNotificationEmail } from "./notifier.js";

// Core intake handler v2 (revision 2). Host code (worker.js) owns HTTP
// concerns. This handler owns submission semantics.
//
// KEY STORAGE: the raw idempotency key, and the raw no-JS token, are bearer
// capabilities. They are never stored and never logged by this code. The
// submissions row stores only SHA-256(key); every lookup hashes first.
//
// AMBIGUOUS COMMIT RULE (corrected): Cloudflare's own D1 guidance warns that
// a timed-out write can commit later, so a negative read-back after a failed
// write is NOT proof of non-storage. The rule here:
//   - A found row is routed through duplicateOrConflict, always: same hash
//     returns the original receipt, different hash returns 409. A receipt is
//     never issued for a payload that does not match the stored one, no
//     matter which error path surfaced the row.
//   - A write error with no row found returns outcome_unknown, with the key
//     preserved for a same-key, same-payload retry or status check. A later
//     negative status check does not change this: absence stays unproven.
//   - The ONLY definite non-storage answer (not_stored_confirmed) is emitted
//     when no write was initiated at all (validation, token, and pathway
//     rejections happen before any write) or when the store itself proves a
//     rollback (code rolled_back_proven, which only a store that executed
//     and verified its own transaction rollback can raise; real D1 errors
//     never carry it).
//
// RECOVERY BEFORE RATE LIMITING: an idempotent retry or recovery lookup for
// an already stored submission is answered before the rate limiter runs, so
// shared-IP callers and people retrying after a timeout can always recover
// their receipt. Only genuinely new submissions consume rate limit budget.

export const RATE_LIMIT = { max: 5, windowMs: 10 * 60 * 1000 };

function duplicateOrConflict(prior, hash) {
  if (prior.data_hash === hash) {
    return { status: 200, body: { receipt_id: prior.receipt_id, received_at: prior.received_at, duplicate: true } };
  }
  return { status: 409, body: { error: "idempotency_key_conflict", receipt_id: prior.receipt_id } };
}

async function readBack(store, keyHash) {
  try { return { settled: true, row: await store.getByIdempotencyKey(keyHash) }; }
  catch { return { settled: false, row: null }; }
}

export async function handleSubmission({ store, formType, fields, ip, ipSecret, now = new Date(), mode, notifyConfig = null }) {
  const validator = VALIDATORS[formType];
  if (!validator) return { status: 404, body: { error: "unknown_form" } };

  if (String(fields.company_website ?? "").trim() !== "") {
    return { status: 400, body: { error: "rejected" } }; // no write initiated
  }

  const { ok, errors, data } = validator(fields);
  if (!ok) return { status: 422, body: { error: "validation_failed", errors } }; // no write initiated

  let rawKey = null;
  let keySource = null;
  if (mode === "fetch") {
    const supplied = String(fields.submission_id ?? "").trim();
    if (!isUuid(supplied)) return { status: 400, body: { error: "idempotency_key_required" } };
    rawKey = supplied; keySource = "client";
  } else if (mode === "server_token") {
    const token = String(fields.intake_token ?? "").trim();
    if (!isUuid(token)) return { status: 400, body: { error: "intake_token_required" } };
    rawKey = token; keySource = "server_token";
  } else {
    return { status: 400, body: { error: "pathway_required" } };
  }

  const keyHash = await sha256Hex(rawKey);
  const hash = await dataHash(formType, data);

  // Recovery first: a stored submission under this key answers now, before
  // rate limiting and before any token expiry check, so a late retry of a
  // committed submission always finds its receipt.
  const priorRead = await readBack(store, keyHash);
  if (priorRead.settled && priorRead.row) return duplicateOrConflict(priorRead.row, hash);
  if (!priorRead.settled) {
    return { status: 503, body: { error: "outcome_unknown", check_by_key: true } };
  }

  if (keySource === "server_token") {
    const tokenRow = await store.getToken(keyHash); // form_tokens also stores only the hash
    if (!tokenRow || tokenRow.form_type !== formType) {
      return { status: 400, body: { error: "intake_token_invalid" } }; // no write initiated
    }
    if (tokenRow.expires_at <= now.toISOString()) {
      // Expiry across an ambiguous retry: no row exists yet, but an earlier
      // attempt may still commit later under this key. The outcome is
      // therefore unknown, not expired-and-dead: the caller is told to check
      // this key's status, and only then decide about a fresh form.
      return { status: 410, body: { error: "intake_token_expired_outcome_unknown", check_by_key: true } };
    }
  }

  // Rate limiting applies to new submissions only.
  const windowStart = new Date(Math.floor(now.getTime() / RATE_LIMIT.windowMs) * RATE_LIMIT.windowMs).toISOString();
  const bucket = (await ipHmac(ipSecret, ip)) + ":" + windowStart;
  let allowed = true;
  try { allowed = await store.rateLimitAllow(bucket, windowStart, RATE_LIMIT.max); }
  catch { allowed = true; /* limiter outage fails open for NEW intake; the tradeoff is documented in README and tested */ }
  if (!allowed) return { status: 429, body: { error: "rate_limited" } }; // no write initiated

  const receiptId = newReceiptId(now);
  const submission = {
    receipt_id: receiptId, form_type: formType, received_at: now.toISOString(),
    idempotency_key: keyHash, key_source: keySource, data_hash: hash,
    ip_hmac: await ipHmac(ipSecret, ip), data,
  };
  // The notification email is built ONCE, here, and frozen into the outbox
  // payload. Retries send these exact bytes under the provider idempotency
  // key; a later configuration change (from, to, base URL) can never alter
  // the payload under a key the provider may already have seen. email_hash
  // lets the worker and the provider model distinguish a concurrent retry
  // (same payload) from a payload conflict (different payload, same key).
  const payload = {
    form_type: formType, receipt_id: receiptId, received_at: submission.received_at,
    name: data.name, city: data.city, state: data.state,
    summary: formType === "search_request" ? data.what_was_lost : "Pilot application",
  };
  if (notifyConfig) {
    payload.email = buildNotificationEmail(payload, notifyConfig);
    payload.email_hash = await sha256Hex(JSON.stringify(payload.email));
  }
  const outboxRow = {
    outbox_id: `ob_${receiptId}`, receipt_id: receiptId, kind: "operator_notification",
    next_attempt_at: now.toISOString(), created_at: now.toISOString(), payload,
  };

  try {
    await store.createSubmissionWithOutbox(submission, outboxRow);
  } catch (err) {
    if (err?.code === "rolled_back_proven") {
      // The store executed and verified its own rollback. This is the only
      // post-initiation path allowed to state non-storage, and real D1
      // errors never produce this code.
      return { status: 503, body: { error: "not_stored_confirmed", retry_with_same_key: true } };
    }
    // Unique violation or any generic error (including D1 errors whose text
    // we do not classify): settle what we can by reading back, and route
    // any found row through the hash comparison. Absence proves nothing.
    const settled = await readBack(store, keyHash);
    if (settled.settled && settled.row) {
      const routed = duplicateOrConflict(settled.row, hash);
      if (routed.status === 200) {
        return { status: 201, body: { ...routed.body, duplicate: false, recovered_after_error: true } };
      }
      return routed; // 409: a competing payload owns this key
    }
    return { status: 503, body: { error: "outcome_unknown", check_by_key: true } };
  }

  return { status: 201, body: { receipt_id: receiptId, received_at: submission.received_at, duplicate: false } };
}

// Status lookups take the raw key as an argument to a function, never as a
// URL path segment at the HTTP layer (worker.js accepts it in a POST body or
// a header only). A negative answer carries an explicit note: absence at
// this moment is not proof the submission was never stored.
export async function statusByKey({ store, key, compareFields = null }) {
  const keyHash = await sha256Hex(String(key ?? ""));
  const row = await store.getByIdempotencyKey(keyHash);
  if (!row) {
    return { status: 404, body: { error: "not_found", note: "No record is visible for this key right now. After an interrupted submission this does not prove nothing was saved: a write can commit after a timeout. Keep the same key and details and retry, or check again later." } };
  }
  const body = { receipt_id: row.receipt_id, form_type: row.form_type, received_at: row.received_at, status: "received" };
  // Payload-aware confirmation: when the caller supplies the fields it
  // believes are stored under this key, the server validates and hashes
  // them exactly as intake does and reports whether they match the stored
  // record. A receipt for a DIFFERENT payload (possible when a key was
  // shared, for example by a duplicated tab whose detection did not fire)
  // must never be presented as "your submission was received", and must
  // never clear the caller's unresolved state.
  if (compareFields) {
    const validator = VALIDATORS[row.form_type];
    if (validator) {
      const { ok, data } = validator(compareFields);
      if (ok) body.match = (await dataHash(row.form_type, data)) === row.data_hash ? "same" : "different";
    }
  }
  return { status: 200, body };
}

export async function receiptStatus({ store, receiptId }) {
  const row = await store.getByReceipt(receiptId);
  if (!row) return { status: 404, body: { error: "not_found" } };
  return { status: 200, body: { receipt_id: row.receipt_id, form_type: row.form_type, received_at: row.received_at, status: "received" } };
}
