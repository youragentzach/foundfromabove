import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { processOutbox, PROVIDER_WINDOW_MS, SAFETY_MARGIN_MS } from "../src/outbox-worker.js";
import { MockNotifier, ResendNotifier, readBodyCapped, BODY_CAP_BYTES } from "../src/notifier.js";
import { reconcileOneWindow } from "../src/reconcile.js";
import worker from "../src/worker.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };
const SEARCH = { name: "TEST", phone: "202-555-0147", email: "t@example.com", what_was_lost: "Pet", city: "C", state: "S" };

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
function wrap(store, overrides) {
  const w = Object.create(Object.getPrototypeOf(store));
  Object.assign(w, store);
  for (const k of ["claimOutbox", "markAccepted", "markFailed", "establishFirstAttempt", "getOutboxById", "renewLease", "freezePayload", "allSubmissions", "allOutbox", "reconcileScan", "reconcileWindow", "getByIdempotencyKey", "rateLimitAllow", "getToken", "createSubmissionWithOutbox"]) {
    if (!overrides[k]) w[k] = (...a) => store[k](...a);
  }
  Object.assign(w, overrides);
  return w;
}
const submit = (store, ip = "203.0.113.1") => handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip, ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });

// A controllable clock: the production code samples nowFn() after every
// await; advancing this clock inside a wrapped store call simulates the
// elapsed time of a slow database operation deterministically.
function fakeClock(start = new Date()) {
  let t = start.getTime();
  return { nowFn: () => new Date(t), advance: (ms) => { t += ms; }, now: () => new Date(t) };
}

test("gate: a read that consumes the remaining horizon means no send (time is re-sampled after the await)", async () => {
  const { store, d1, cleanup } = memStore();
  await submit(store);
  const clock = fakeClock();
  // First attempt 200ms from the cutoff, in fake time.
  const firstAttempt = new Date(clock.now().getTime() - (PROVIDER_WINDOW_MS - SAFETY_MARGIN_MS - 200));
  d1.db.prepare("UPDATE notification_outbox SET first_attempt_at = ?").run(firstAttempt.toISOString());
  const slow = wrap(store, { getOutboxById: async (id) => { const r = await store.getOutboxById(id); clock.advance(1000); return r; } });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: slow, notifier, workerId: "W", nowFn: clock.nowFn });
  assert.equal(notifier.calls.length, 0);
  assert.equal(out.results[0].outcome, "provider_window_expired_escalated");
  cleanup();
});

test("gate: a renewal that itself consumes the send window means no send (post-renewal re-check)", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const clock = fakeClock();
  const slow = wrap(store, { renewLease: async (...a) => { const r = await store.renewLease(...a); clock.advance(30000); return r; } });
  const notifier = new MockNotifier();
  // sendTimeout 10s + 5s buffer = 15s must remain after renewal; the
  // renewal consumed 30s of the gate lease, so the gate must refuse.
  const out = await processOutbox({ store: slow, notifier, workerId: "W", nowFn: clock.nowFn, leaseMs: 20000, sendTimeoutMs: 10000 });
  assert.equal(notifier.calls.length, 0);
  assert.equal(out.results[0].outcome, "skipped_lease_lost");
  cleanup();
});

test("gate: a stale read showing the old owner cannot authorize a send after a reclaim (the renewal write is the proof)", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  let snapshot = null;
  const stale = wrap(store, {
    getOutboxById: async (id) => {
      if (!snapshot) { snapshot = await store.getOutboxById(id); return snapshot; }
      // Return the pre-reclaim snapshot even though B has since claimed.
      return snapshot;
    },
  });
  const notifier = {
    calls: 0,
    notify: async () => { notifier.calls += 1; return { accepted: true, providerMessageId: "m" }; },
  };
  // Drive A's flow manually up to the gate is not possible; instead let A
  // process with a store whose claim hands the row to A, then B reclaims
  // during A's establish read-back, and A's gate read returns the stale
  // snapshot. The gate renewal must fail on the epoch and stop the send.
  const racing = wrap(store, {
    getOutboxById: async (id) => {
      const current = await store.getOutboxById(id);
      if (current && current.lease_owner === "W") {
        const future = new Date(Date.now() + 10 * 60 * 1000);
        await store.claimOutbox({ workerId: "B", nowIso: future.toISOString(), leaseExpiresIso: new Date(future.getTime() + 60000).toISOString(), limit: 5 });
        return current; // stale: still shows W as owner
      }
      return current;
    },
  });
  void stale;
  const out = await processOutbox({ store: racing, notifier, workerId: "W", leaseMs: 300 });
  assert.equal(notifier.calls, 0, "the fenced renewal gate must refuse after the reclaim, whatever the stale read said");
  assert.equal(out.results[0].outcome, "skipped_lease_lost");
  cleanup();
});

// ---------- capped response bodies ----------

function streamOf(chunks) {
  let i = 0;
  return new ReadableStream({
    pull(controller) {
      if (i < chunks.length) { controller.enqueue(chunks[i]); i += 1; }
      else controller.close();
    },
  });
}
const enc = (s) => new TextEncoder().encode(s);

test("capped reads: an oversized error body is truncated mid-stream and classed unknown, never parsed past the cap", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const big = JSON.stringify({ name: "invalid_idempotent_request", pad: "x".repeat(10000) });
  const fetchFn = async () => ({ ok: false, status: 409, body: streamOf([enc(big)]) });
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "F", to: "T", operatorBaseUrl: "https://x.invalid" });
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "provider_409_unknown_escalated", "a name that only fits beyond the cap is not evidence");
  cleanup();
});

test("capped reads: the reader stops at the cap instead of draining the stream", async () => {
  let pulls = 0;
  const stream = new ReadableStream({
    pull(controller) { pulls += 1; controller.enqueue(new Uint8Array(1024).fill(65)); },
  });
  const { text, truncated } = await readBodyCapped({ body: stream });
  assert.equal(truncated, true);
  assert.ok(text.length <= BODY_CAP_BYTES);
  assert.ok(pulls <= 6, `reader must cancel near the cap, pulled ${pulls} chunks`);
});

test("capped reads: an oversized 2xx body is accepted with the ID flagged missing, not parsed for an ID beyond the cap", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const big = JSON.stringify({ id: "msg_late", pad: "y".repeat(9000) });
  const fetchFn = async () => ({ ok: true, status: 200, body: streamOf([enc(big)]) });
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "F", to: "T", operatorBaseUrl: "https://x.invalid" });
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted");
  assert.equal(out.results[0].provider_id_missing, true);
  cleanup();
});

// ---------- native conflict guidance ----------

const ENV = { IP_HASH_SECRET: SECRET, OPERATOR_TOKEN: "op", ALLOWED_ORIGINS: "https://foundfromabove.com,https://intake.foundfromabove.com", OPERATOR_BASE_URL: "https://intake.example.invalid", RESEND_API_KEY: "k", NOTIFY_FROM: "F", NOTIFY_TO: "T" };

test("native 409: delayed first commit and competing copies get reconciliation-first guidance", async () => {
  const { store, cleanup } = memStore();
  const env = { ...ENV, DB: store.db };
  const getForm = async () => {
    const res = await worker.fetch(new Request("https://intake.foundfromabove.com/intake/form/search-request"), env, {});
    const html = await res.text();
    return html.match(/name="intake_token" value="([^"]+)"/)[1];
  };
  const postNative = (token, fields) => worker.fetch(new Request("https://intake.foundfromabove.com/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", origin: "https://intake.foundfromabove.com" },
    body: new URLSearchParams({ intake_token: token, ...fields }).toString(),
  }), env, {});
  const token = await getForm();
  const first = await postNative(token, SEARCH);
  assert.equal(first.status, 200);
  const conflict = await postNative(token, { ...SEARCH, name: "DIFFERENT DETAILS" });
  assert.equal(conflict.status, 409);
  const text = await conflict.text();
  assert.ok(text.includes("not necessarily yours"), "identity of the stored submission must not be assumed");
  assert.ok(text.includes("Do not start a new submission yet"), "reconciliation comes before any new submission");
  assert.ok(!text.includes("original submission was not changed"));
  assert.ok(!text.includes("you will see the original receipt again"));
  cleanup();
});

// ---------- forms conflict wording ----------

test("both staged forms: the 409 branch keeps the snapshot and never claims the original was stored unchanged", async () => {
  for (const name of ["request.html", "apply.html"]) {
    const html = readFileSync(join(HERE, "..", "forms", name), "utf8");
    assert.ok(html.includes("A different submission is stored under this reference"), name);
    assert.ok(html.includes("kept, not cleared"), name);
    assert.ok(!html.includes("was not changed, and the new details were not saved"), name);
  }
});

// ---------- reconciliation: scheduled caller, cursor cycling under mutation ----------

test("reconcile windows: the scheduled caller advances persisted cursors, wraps on completion, and sees mutations on the pass that reaches them", async () => {
  const { store, d1, cleanup } = memStore();
  const nowIso = new Date().toISOString();
  const payload = JSON.stringify({ email: { to: "ops@example.com" }, email_hash: "h" });
  const insS = d1.db.prepare(`INSERT INTO submissions (receipt_id, form_type, received_at, idempotency_key, key_source, data_hash, ip_hmac, data_json) VALUES (?, 'search_request', ?, ?, 'client', 'h', 'ip', '{}')`);
  const insO = d1.db.prepare(`INSERT INTO notification_outbox (outbox_id, receipt_id, kind, payload_json, status, attempts, next_attempt_at, lease_epoch, provider_message_id) VALUES (?, ?, 'operator_notification', ?, 'accepted', 1, ?, 0, 'm')`);
  for (let i = 0; i < 10; i++) { insS.run(`R${i}`, nowIso, `k${i}`); insO.run(`ob${i}`, `R${i}`, payload, nowIso); }
  const w1 = await reconcileOneWindow({ store, now: new Date(), limit: 4 });
  assert.equal(w1.coverage.complete, false);
  assert.ok(w1.coverage.outbox_cursor > 0, "cursor persisted and advanced");
  // Mutations mid-pass: a row ahead of the cursor dies; a new row arrives
  // behind the cursor (it belongs to the NEXT pass: documented lag).
  d1.db.prepare("UPDATE notification_outbox SET status = 'dead', last_error = 'boom' WHERE receipt_id = 'R9'").run();
  insS.run("R-new", nowIso, "k-new"); insO.run("ob-new", "R-new", payload, nowIso);
  let last = w1;
  const seen = [...w1.problems];
  for (let i = 0; i < 6 && !last.coverage.complete; i++) { last = await reconcileOneWindow({ store, now: new Date(), limit: 4 }); seen.push(...last.problems); }
  assert.equal(last.coverage.complete, true);
  assert.equal(last.coverage.outbox_cursor, 0, "cursor wraps to 0 when a pass completes");
  assert.ok(seen.some(pr => pr.type === "notification_dead" && pr.receipt_id === "R9"), "a mutation ahead of the cursor is seen by the pass that reaches it");
  cleanup();
});

test("reconcile window queries use the rowid index locally; D1 rows-read remains a platform check", async () => {
  const { d1, cleanup } = memStore();
  const plan = d1.db.prepare(`EXPLAIN QUERY PLAN SELECT rowid AS _rid, * FROM notification_outbox WHERE rowid > ? ORDER BY rowid LIMIT ?`).all(0, 10);
  const text = JSON.stringify(plan);
  assert.ok(/SCAN notification_outbox|USING INTEGER PRIMARY KEY/i.test(text), `window scan should be a rowid-ordered scan, got: ${text}`);
  cleanup();
});

function failingStream(prefix) {
  let sent = false;
  return new ReadableStream({
    pull(controller) {
      if (!sent) { sent = true; controller.enqueue(new TextEncoder().encode(prefix)); }
      else controller.error(new Error("stream_broke_mid_body"));
    },
  });
}

test("capped reads: a valid 409 prefix followed by a stream failure is unclassifiable, never a parsed conflict", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const fetchFn = async () => ({ ok: false, status: 409, body: failingStream('{"name":"invalid_idempotent_request","message":"payload differs"') });
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "F", to: "T", operatorBaseUrl: "https://x.invalid" });
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "provider_409_unknown_escalated", "the partial prefix must not be trusted as a complete classification");
  cleanup();
});

test("capped reads: a valid 2xx ID prefix followed by a stream failure is accepted with the ID flagged missing, never verified", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const fetchFn = async () => ({ ok: true, status: 200, body: failingStream('{"id":"msg_unverified"') });
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "F", to: "T", operatorBaseUrl: "https://x.invalid" });
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted", "acceptance rests on the 2xx status, not on the body");
  assert.equal(out.results[0].provider_id_missing, true);
  assert.equal(out.results[0].provider_message_id, null, "an ID from a failed stream is not evidence");
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "accepted");
  assert.equal(row.provider_message_id, null);
  cleanup();
});
