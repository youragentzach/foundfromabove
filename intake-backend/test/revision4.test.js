import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission, statusByKey } from "../src/intake.js";
import { processOutbox, PROVIDER_WINDOW_MS, SAFETY_MARGIN_MS } from "../src/outbox-worker.js";
import { MockNotifier, ResendNotifier, buildNotificationEmail } from "../src/notifier.js";
import { reconcile } from "../src/reconcile.js";
import { sha256Hex } from "../src/ids.js";
import { decideStatusCheck, resolveNotStored } from "../src/client-recovery.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const SEARCH = {
  name: "TEST DO NOT DISPATCH", phone: "202-555-0147", email: "test@example.com",
  what_was_lost: "Pet", city: "TEST", state: "TEST", urgency: "Today",
  property_details: "Synthetic", description: "Synthetic",
};
const CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
function wrap(store, overrides) {
  const w = Object.create(Object.getPrototypeOf(store));
  Object.assign(w, store);
  for (const k of ["createSubmissionWithOutbox", "getByIdempotencyKey", "rateLimitAllow", "getToken", "claimOutbox", "markAccepted", "markFailed", "establishFirstAttempt", "getOutboxById", "renewLease", "freezePayload", "allSubmissions", "allOutbox", "reconcileScan"]) {
    if (!overrides[k]) w[k] = (...a) => store[k](...a);
  }
  Object.assign(w, overrides);
  return w;
}
const submit = (store, { fields = SEARCH, key = randomUUID(), ip = "203.0.113.10", notifyConfig = CFG, now } = {}) =>
  handleSubmission({ store, formType: "search_request", fields: { ...fields, submission_id: key }, ip, ipSecret: SECRET, mode: "fetch", notifyConfig, now });
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

// ---------- live clock (production default clock path: no nowFn injected) ----------

test("live clock: a slow first send does not make the second row act on stale time", async () => {
  const { store, cleanup } = memStore();
  await submit(store, { ip: "203.0.113.1" });
  await submit(store, { ip: "203.0.113.2" });
  const slow = {
    calls: 0,
    notify: async () => { slow.calls += 1; await sleep(300); return { accepted: true, providerMessageId: "m" + slow.calls }; },
  };
  // Lease is 250ms: under a captured-at-invocation clock the second row's
  // renewal and pre-send checks would run on time that is 300ms stale.
  const out = await processOutbox({ store, notifier: slow, workerId: "W", leaseMs: 250 });
  assert.deepEqual(out.results.map(r => r.outcome), ["accepted", "accepted"]);
  cleanup();
});

test("live clock: the horizon cutoff crossing during an earlier send stops the later send", async () => {
  const { store, d1, cleanup } = memStore();
  const a = await submit(store, { ip: "203.0.113.3" });
  const b = await submit(store, { ip: "203.0.113.4" });
  // Give B a first attempt whose cutoff is ~250ms from now, and make B due
  // after A in claim order.
  const cutoffInMs = 250;
  const firstAttempt = new Date(Date.now() - (PROVIDER_WINDOW_MS - SAFETY_MARGIN_MS - cutoffInMs)).toISOString();
  d1.db.prepare("UPDATE notification_outbox SET first_attempt_at = ?, next_attempt_at = ? WHERE receipt_id = ?")
    .run(firstAttempt, new Date(Date.now() + 100000).toISOString(), b.body.receipt_id);
  d1.db.prepare("UPDATE notification_outbox SET next_attempt_at = ? WHERE receipt_id = ?")
    .run(new Date(Date.now() - 1000).toISOString(), a.body.receipt_id);
  // B is not due yet by next_attempt_at; make it due but ordered after A.
  d1.db.prepare("UPDATE notification_outbox SET next_attempt_at = ? WHERE receipt_id = ?")
    .run(new Date(Date.now() - 500).toISOString(), b.body.receipt_id);
  const notifier = {
    calls: [],
    notify: async (payload) => { notifier.calls.push(payload.receipt_id); await sleep(400); return { accepted: true, providerMessageId: "m" }; },
  };
  const out = await processOutbox({ store, notifier, workerId: "W", leaseMs: 60000 });
  const bResult = out.results.find(r => r.receipt_id === b.body.receipt_id);
  assert.equal(notifier.calls.filter(id => id === b.body.receipt_id).length, 0, "B must not be sent after its cutoff crossed during A's send");
  assert.equal(bResult.outcome, "provider_window_expired_escalated");
  cleanup();
});

test("live clock: a lease reclaimed by another worker mid-batch is detected at the pre-send check", async () => {
  const { store, cleanup } = memStore();
  const fileStore = store;
  await submit(fileStore, { ip: "203.0.113.5" });
  const second = await submit(fileStore, { ip: "203.0.113.6" });
  const notifier = {
    calls: [],
    notify: async (payload) => {
      notifier.calls.push(payload.receipt_id);
      if (notifier.calls.length === 1) {
        // While row 1 is sending, time passes and another worker reclaims row 2.
        const future = new Date(Date.now() + 10 * 60 * 1000);
        await fileStore.claimOutbox({ workerId: "other", nowIso: future.toISOString(), leaseExpiresIso: new Date(future.getTime() + 60000).toISOString(), limit: 10 });
      }
      return { accepted: true, providerMessageId: "m" };
    },
  };
  const out = await processOutbox({ store: fileStore, notifier, workerId: "W", leaseMs: 300 });
  const secondResult = out.results.find(r => r.receipt_id === second.body.receipt_id);
  assert.equal(notifier.calls.filter(id => id === second.body.receipt_id).length, 0);
  assert.equal(secondResult.outcome, "skipped_lease_lost");
  cleanup();
});

// ---------- real adapter error parsing, through the worker ----------

function resendWith(fakeFetch) {
  return new ResendNotifier({ fetchFn: fakeFetch, apiKey: "test", from: CFG.from, to: CFG.to, operatorBaseUrl: CFG.operatorBaseUrl });
}
const fakeResponse = (status, bodyText) => async () => ({ ok: status >= 200 && status < 300, status, text: async () => bodyText, json: async () => JSON.parse(bodyText || "{}") });

test("adapter: invalid_idempotent_request 409 reaches the worker's payload-conflict escalation", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const notifier = resendWith(fakeResponse(409, JSON.stringify({ name: "invalid_idempotent_request", message: "Payload differs" })));
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "provider_payload_conflict_escalated");
  assert.equal((await store.allOutbox())[0].last_error, "provider_idempotency_payload_conflict");
  cleanup();
});

test("adapter: concurrent_idempotent_requests 409 is retryable; an unknown or malformed 409 escalates conservatively", async () => {
  const { store, cleanup } = memStore();
  await submit(store, { ip: "203.0.113.7" });
  const concurrent = resendWith(fakeResponse(409, JSON.stringify({ name: "concurrent_idempotent_requests" })));
  const out1 = await processOutbox({ store, notifier: concurrent, workerId: "W" });
  assert.equal(out1.results[0].outcome, "retry");
  assert.equal((await store.allOutbox())[0].last_error, "provider_409_in_flight");

  const { store: store2, cleanup: cleanup2 } = memStore();
  await submit(store2, {});
  const malformed = resendWith(fakeResponse(409, "<html>not json</html>"));
  const out2 = await processOutbox({ store: store2, notifier: malformed, workerId: "W" });
  assert.equal(out2.results[0].outcome, "provider_409_unknown_escalated");
  assert.equal((await store2.allOutbox())[0].status, "dead");
  cleanup(); cleanup2();
});

test("adapter: acceptance without a message ID is flagged for reconciliation", async () => {
  const { store, cleanup } = memStore();
  const r = await submit(store, {});
  const notifier = resendWith(fakeResponse(200, JSON.stringify({})));
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted");
  assert.equal(out.results[0].provider_id_missing, true);
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "accepted_without_provider_id" && p.receipt_id === r.body.receipt_id));
  cleanup();
});

// ---------- frozen payload recovery ----------

const freezeArgs = (cfg) => ({
  freezeConfig: cfg,
  buildEmail: (payload, c) => buildNotificationEmail(payload, c),
  hashEmail: async (email) => sha256Hex(JSON.stringify(email)),
});

test("freeze: a row enqueued during an outage is frozen once after restoration and then sent with those bytes", async () => {
  const { store, cleanup } = memStore();
  await submit(store, { notifyConfig: null }); // enqueued with no email
  const row0 = (await store.allOutbox())[0];
  assert.equal(row0.payload.email, undefined);
  let sent = null;
  const fetchFn = async (url, init) => { sent = JSON.parse(init.body); return { ok: true, status: 200, text: async () => "{}", json: async () => ({ id: "msg_9" }) }; };
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "X", to: "Y", operatorBaseUrl: "Z" });
  const out = await processOutbox({ store, notifier, workerId: "W", ...freezeArgs(CFG) });
  assert.equal(out.results[0].outcome, "accepted");
  assert.equal(sent.to, CFG.to, "the frozen email, not the notifier's own config, is what gets sent");
  const row = (await store.allOutbox())[0];
  assert.equal(row.payload.email.to, CFG.to);
  assert.ok(row.payload.email_hash);
  cleanup();
});

test("freeze: without configuration the row stays pending and alertable, and is never sent", async () => {
  const { store, cleanup } = memStore();
  await submit(store, { notifyConfig: null });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "payload_unfrozen_no_config");
  assert.equal(notifier.calls.length, 0);
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "payload_unfrozen"));
  cleanup();
});

test("freeze: competing workers cannot refreeze; the second worker sends the first worker's frozen bytes", async () => {
  const { store, cleanup } = memStore();
  await submit(store, { notifyConfig: null });
  const cfgA = { ...CFG, to: "first@example.com" };
  const cfgB = { ...CFG, to: "second@example.com" };
  let sentTo = null;
  const fetchFn = async (url, init) => { sentTo = JSON.parse(init.body).to; return { ok: true, status: 200, text: async () => "{}", json: async () => ({ id: "m" }) }; };
  const notifier = new ResendNotifier({ fetchFn, apiKey: "k", from: "X", to: "Y", operatorBaseUrl: "Z" });
  // Worker A claims and freezes, then its mark fails (simulated crash window).
  const crashAfterFreeze = wrap(store, { markAccepted: async () => { throw new Error("died"); } });
  const outA = await processOutbox({ store: crashAfterFreeze, notifier, workerId: "A", leaseMs: 500, ...freezeArgs(cfgA) });
  assert.equal(outA.results[0].outcome, "accepted_observed_unmarked");
  assert.equal(sentTo, "first@example.com");
  await sleep(700); // A's lease expires
  sentTo = null;
  const outB = await processOutbox({ store, notifier, workerId: "B", leaseMs: 60000, ...freezeArgs(cfgB) });
  assert.equal(outB.results[0].outcome, "accepted_from_observation");
  assert.equal(sentTo, null, "B sends nothing: A's acceptance is already durable evidence, so there is no second send at all");
  assert.equal((await store.allOutbox())[0].payload.email.to, "first@example.com", "the frozen payload is still A's; B's config never touched it");
  cleanup();
});

test("freeze: a row that already attempted without a payload is escalated, never repaired", async () => {
  const { store, d1, cleanup } = memStore();
  await submit(store, { notifyConfig: null });
  d1.db.prepare("UPDATE notification_outbox SET first_attempt_at = ?").run(new Date().toISOString());
  const notifier = new MockNotifier();
  const out = await processOutbox({ store, notifier, workerId: "W", ...freezeArgs(CFG) });
  assert.equal(out.results[0].outcome, "payload_missing_escalated");
  assert.equal(notifier.calls.length, 0);
  assert.equal((await store.allOutbox())[0].last_error, "payload_missing_after_first_attempt");
  cleanup();
});

// ---------- not_stored_confirmed settles only its own attempt ----------

test("sequence: an earlier delayed commit lands after a retry's proven rollback, and the receipt is then recovered", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  let release, signalFirst;
  const firstReached = new Promise(r => { signalFirst = r; });
  const gate = new Promise(r => { release = r; });
  let call = 0;
  const wrapped = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => {
      call += 1;
      if (call === 1) { signalFirst(); await gate; return store.createSubmissionWithOutbox(s, o); } // first write: delayed, then commits
      const e = new Error("rolled back"); e.code = "rolled_back_proven"; throw e; // the retry: proven rollback
    },
  });
  const attempt1 = handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.20", ipSecret: SECRET, mode: "fetch" });
  await Promise.race([firstReached, attempt1.then(() => { throw new Error("first attempt missed hook"); })]);
  const attempt2 = await handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.20", ipSecret: SECRET, mode: "fetch" });
  assert.equal(attempt2.body.error, "not_stored_confirmed", "the retry's own rollback is proven");
  release();
  const first = await attempt1;
  assert.equal(first.status, 201, "the earlier write commits late, after the retry rolled back");
  const attempt3 = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.20", ipSecret: SECRET, mode: "fetch" });
  assert.equal(attempt3.status, 200);
  assert.equal(attempt3.body.receipt_id, first.body.receipt_id);
  // Client-side rule: with an unknown attempt in history, not_stored must not clear.
  assert.deepEqual(resolveNotStored({ attempts: 2, unknownSeen: true }), { clear: false, reason: "rollback_proves_this_attempt_only" });
  // Tab-local counters can never prove a global first attempt: a cloned
  // or suspended tab may hold its own in-flight attempt on this key.
  assert.deepEqual(resolveNotStored({ attempts: 1, unknownSeen: false }), { clear: false, reason: "rollback_proves_this_attempt_only" });
  cleanup();
});

// ---------- payload-aware status confirmation ----------

test("status check compares payloads: same confirms, different refuses to clear", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  await submit(store, { key });
  const same = await statusByKey({ store, key, compareFields: SEARCH });
  assert.equal(same.body.match, "same");
  const different = await statusByKey({ store, key, compareFields: { ...SEARCH, description: "Someone else's details" } });
  assert.equal(different.body.match, "different");
  assert.deepEqual(decideStatusCheck({ found: true, match: "same" }), { clear: true, action: "confirmed_mine" });
  assert.deepEqual(decideStatusCheck({ found: true, match: "different" }), { clear: false, action: "different_payload_holds_key" });
  assert.deepEqual(decideStatusCheck({ found: true, match: undefined }), { clear: false, action: "exists_unverified" });
  for (const name of ["request.html", "apply.html"]) {
    const html = readFileSync(join(HERE, "..", "forms", name), "utf8");
    assert.ok(html.includes("holds a record with different details"), `${name}: wireCheck must be payload-aware`);
    assert.ok(html.includes("the reference stays unresolved"), `${name}: not_stored must preserve history`);
  }
  cleanup();
});
