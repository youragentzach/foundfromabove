// Notification adapters. Nothing in this file sends anything during review:
// adapters are constructed with injected fetch functions and are only ever
// called by tests with fakes. No API key exists in this workspace.
//
// ACCEPTED IS NOT DELIVERED. A provider 2xx means the provider accepted the
// send request and returned a message ID. It does not mean the email reached
// an inbox. Delivery, bounce, and complaint truth lives in provider events
// (webhooks), which are NOT implemented in v2: see LIMITATIONS.md, where
// authenticated delivery events are listed as a production blocker. The
// outbox therefore records status 'accepted' with the provider message ID,
// and no code or copy in v2 claims delivery.
//
// Provider candidate: Resend. Assumptions, unverified (no account exists):
//   - POST https://api.resend.com/emails with a Bearer key sends one email
//     and returns JSON containing the message id.
//   - An "Idempotency-Key" header dedupes retries for 24 HOURS ONLY. Past
//     that window the same key can produce a second send, so the outbox
//     stops auto-retrying at the window and escalates (outbox-worker.js).
//   - A duplicate idempotency key used while the first request is still in
//     flight can return HTTP 409; the outbox treats 409 as retryable, not
//     as failure or success.

export function operatorRecordUrl(baseUrl, receiptId) {
  return `${String(baseUrl).replace(/\/$/, "")}/operator/receipts/${receiptId}`;
}

export function buildNotificationEmail(payload, { from, to, operatorBaseUrl }) {
  const url = operatorRecordUrl(operatorBaseUrl, payload.receipt_id);
  const subject = payload.form_type === "search_request"
    ? `New search request: Found From Above (${payload.receipt_id})`
    : `New pilot application: Found From Above (${payload.receipt_id})`;
  const text = [
    `Receipt: ${payload.receipt_id}`,
    `Type: ${payload.form_type}`,
    `Received: ${payload.received_at}`,
    `Name: ${payload.name}`,
    `Location: ${payload.city}, ${payload.state}`,
    `Summary: ${payload.summary}`,
    ``,
    `Operator record (sign-in required): ${url}`,
    `This notification may repeat: the receipt ID identifies the same event.`,
  ].join("\n");
  return { from, to, subject, text };
}

// Read a response body with a hard cap, enforced WHILE streaming: chunks
// are accumulated only until the cap is reached, then the stream is
// cancelled, so an oversized or never-ending body is never fully buffered.
// (The previous implementation awaited the whole body and sliced it after
// the fact, which capped nothing.) Bodies that exceed the cap are reported
// as truncated and must be treated as unparseable: a name or ID that might
// appear beyond the cap is not evidence. Test doubles without a stream
// fall back to text(), which cannot enforce the cap mid-flight; real
// fetch Responses always expose a stream.
export const BODY_CAP_BYTES = 4096;
export async function readBodyCapped(res, capBytes = BODY_CAP_BYTES) {
  if (res.body && typeof res.body.getReader === "function") {
    const reader = res.body.getReader();
    const chunks = [];
    let total = 0;
    let truncated = false;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        total += value.byteLength;
        if (total > capBytes) { truncated = true; break; }
        chunks.push(value);
      }
    } catch {
      // A stream failure mid-body makes the body UNPARSEABLE, however
      // valid the prefix looked: a name or ID read from a partial body
      // was never verified against a complete response. Discard the
      // prefix entirely and report the body as truncated, which both
      // callers already treat as unclassifiable (409 escalates as
      // unknown; 2xx is accepted with the ID flagged missing, and
      // acceptance stays separate from any delivery claim).
      return { text: "", truncated: true };
    }
    if (truncated) { try { await reader.cancel(); } catch {} }
    const buf = new Uint8Array(chunks.reduce((n, c) => n + c.byteLength, 0));
    let off = 0;
    for (const c of chunks) { buf.set(c, off); off += c.byteLength; }
    return { text: new TextDecoder().decode(buf), truncated };
  }
  if (typeof res.text === "function") {
    const text = await res.text();
    return { text: text.slice(0, capBytes), truncated: text.length > capBytes };
  }
  if (typeof res.json === "function") {
    try { return { text: JSON.stringify(await res.json()), truncated: false }; } catch { return { text: "", truncated: false }; }
  }
  return { text: "", truncated: false };
}

export class ResendNotifier {
  constructor({ fetchFn, apiKey, from, to, operatorBaseUrl }) {
    this.fetchFn = fetchFn; this.apiKey = apiKey;
    this.from = from; this.to = to; this.operatorBaseUrl = operatorBaseUrl;
  }
  async notify(payload, { idempotencyKey }) {
    // The email must be the one frozen into the outbox payload at enqueue
    // time. Rebuilding it here from current configuration could change the
    // bytes under a provider idempotency key already in use, which is how
    // silent payload conflicts happen. Missing frozen payload is a hard
    // error, never a rebuild.
    const email = payload?.email;
    if (!email) { const e = new Error("provider_payload_missing"); e.code = "provider_payload_missing"; throw e; }
    const res = await this.fetchFn("https://api.resend.com/emails", {
      method: "POST",
      headers: {
        "authorization": `Bearer ${this.apiKey}`,
        "content-type": "application/json",
        "idempotency-key": idempotencyKey,
      },
      body: JSON.stringify(email),
    });
    if (!res.ok) {
      // Parse the provider's error body, bounded: read at most a few KB and
      // never trust its shape. Resend documents two distinct 409 meanings
      // in the body's "name": invalid_idempotent_request (same key,
      // different payload: a conflict, never retry) and
      // concurrent_idempotent_requests (same key, same payload, first send
      // still in flight: retryable). Any other 409, including a malformed
      // body we cannot classify, is provider_409_unknown and the worker
      // escalates it conservatively rather than guessing.
      let name = null;
      try {
        const { text, truncated } = await readBodyCapped(res);
        if (!truncated) {
          const parsed = JSON.parse(text);
          name = parsed?.name ?? parsed?.error?.name ?? parsed?.code ?? null;
        }
      } catch { name = null; }
      const err = new Error(`provider_http_${res.status}`);
      err.status = res.status;
      if (res.status === 409 && name === "invalid_idempotent_request") err.code = "provider_idempotency_payload_conflict";
      else if (res.status === 409 && name === "concurrent_idempotent_requests") err.code = "provider_409_in_flight";
      else if (res.status === 409) err.code = "provider_409_unknown";
      throw err;
    }
    let providerMessageId = null;
    try {
      const { text, truncated } = await readBodyCapped(res);
      if (!truncated && text) providerMessageId = JSON.parse(text)?.id ?? null;
    } catch { /* a 2xx with an unparseable or oversized body still means accepted, ID unknown */ }
    // An acceptance without a message ID is accepted but uncorrelatable:
    // flag it so reconciliation can surface it instead of treating the
    // record as fully proven.
    return { accepted: true, providerMessageId, providerIdMissing: providerMessageId === null };
  }
}

// Fail-closed adapter used when provider configuration is missing or
// incomplete. It never reports success: every call throws a coded error the
// outbox worker recognizes, leaving rows pending and alertable instead of
// falsely accepted. There is no mock fallback in production wiring.
export class UnconfiguredNotifier {
  async notify() {
    const err = new Error("provider_not_configured");
    err.code = "provider_not_configured";
    throw err;
  }
}

// Test double that models the provider properties the design depends on,
// including the ones the previous mock hid:
//   - 24 hour idempotency window on an injectable clock: the same key inside
//     the window is one effective send; after the window it is a NEW send.
//   - A concurrent call with a key whose first send is still in flight
//     throws HTTP 409.
//   - "Effective sends" counts provider-side emails, so tests can see the
//     duplicate a post-window retry would create.
export class MockNotifier {
  constructor({ failTimes = 0, alwaysFail = false, nowFn = () => Date.now(), windowMs = 24 * 60 * 60 * 1000, hangMs = 0 } = {}) {
    this.calls = []; this.effectiveSends = [];
    this.failTimes = failTimes; this.alwaysFail = alwaysFail;
    this.nowFn = nowFn; this.windowMs = windowMs; this.hangMs = hangMs;
    this.seen = new Map(); this.inFlight = new Set();
  }
  async notify(payload, { idempotencyKey }) {
    this.calls.push({ payload, idempotencyKey });
    const hash = payload?.email_hash ?? null;
    const prior = this.seen.get(idempotencyKey);
    if (prior && hash && prior.hash && prior.hash !== hash) {
      // Same provider key, different payload: a conflict, not a retry. This
      // must never be blindly retried; the worker escalates it.
      const err = new Error("provider_idempotency_payload_conflict");
      err.status = 409; err.code = "provider_idempotency_payload_conflict";
      throw err;
    }
    if (this.inFlight.has(idempotencyKey)) {
      // Same key, same payload, first send still in flight: retryable.
      const err = new Error("provider_http_409");
      err.status = 409; err.code = "provider_409_in_flight";
      throw err;
    }
    if (this.alwaysFail || this.failTimes > 0) {
      if (this.failTimes > 0) this.failTimes -= 1;
      throw new Error("mock_notify_failure");
    }
    this.inFlight.add(idempotencyKey);
    try {
      if (this.hangMs > 0) await new Promise(r => setTimeout(r, this.hangMs));
      const now = this.nowFn();
      if (!prior || now - prior.at > this.windowMs) {
        const record = { key: idempotencyKey, payload, at: now, hash, providerMessageId: `mock_${this.effectiveSends.length + 1}` };
        this.seen.set(idempotencyKey, record);
        this.effectiveSends.push(record);
        return { accepted: true, providerMessageId: record.providerMessageId };
      }
      return { accepted: true, providerMessageId: prior.providerMessageId };
    } finally {
      this.inFlight.delete(idempotencyKey);
    }
  }
}
