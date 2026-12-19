import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { processOutbox, SAFETY_MARGIN_MS, PROVIDER_WINDOW_MS } from "../src/outbox-worker.js";
import { MockNotifier } from "../src/notifier.js";
import { reconcile } from "../src/reconcile.js";
import { makeWorker } from "../src/worker.js";
import { sha256Hex } from "../src/ids.js";
import { decideOnLoad, decideOnSubmit, isDefiniteOutcome } from "../src/client-recovery.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const NOTIFY_CFG = { from: "FFA <sender@example.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };

const ENV = {
  IP_HASH_SECRET: SECRET, OPERATOR_TOKEN: "test-operator-token",
  ALLOWED_ORIGINS: "https://foundfromabove.com", OPERATOR_BASE_URL: "https://intake.example.invalid",
  RESEND_API_KEY: "test-key-not-real", NOTIFY_FROM: "Found From Above <sender@example.com>", NOTIFY_TO: "operator@example.com",
};
const SEARCH = {
  name: "TEST DO NOT DISPATCH", phone: "202-555-0147", email: "test@example.com",
  what_was_lost: "Pet", city: "TEST", state: "TEST", urgency: "Today",
  property_details: "Synthetic", description: "Synthetic",
};

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
function wrap(store, overrides) {
  const w = Object.create(Object.getPrototypeOf(store));
  Object.assign(w, store);
  for (const k of ["createSubmissionWithOutbox", "getByIdempotencyKey", "getByReceipt", "rateLimitAllow", "getToken", "claimOutbox", "markAccepted", "markFailed", "establishFirstAttempt", "getOutboxById", "renewLease", "allSubmissions", "allOutbox", "reconcileScan", "issueToken", "pruneExpiredTokens", "pruneRateLimits"]) {
    if (!overrides[k]) w[k] = (...a) => store[k](...a);
  }
  Object.assign(w, overrides);
  return w;
}
const submit = (store, { fields = SEARCH, key = randomUUID(), ip = "203.0.113.10", mode = "fetch", formType = "search_request", now, notifyConfig = NOTIFY_CFG } = {}) =>
  handleSubmission({ store, formType, fields: { ...fields, submission_id: key }, ip, ipSecret: SECRET, mode, now, notifyConfig });

// ---------- first-attempt discipline ----------

test("first attempt: a failed establish write means the provider is never called", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const wrapped = wrap(store, { establishFirstAttempt: async () => { throw new Error("d1_write_failed"); } });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: wrapped, notifier, workerId: "W", now: new Date() });
  assert.equal(out.results[0].outcome, "first_attempt_unresolved");
  assert.equal(notifier.calls.length, 0);
  cleanup();
});

test("first attempt: an ambiguous establish (write ok, read-back missing the timestamp) means no send", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const wrapped = wrap(store, {
    getOutboxById: async (id) => { const row = await store.getOutboxById(id); return { ...row, first_attempt_at: null }; },
  });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: wrapped, notifier, workerId: "W", now: new Date() });
  assert.equal(out.results[0].outcome, "first_attempt_unresolved");
  assert.equal(notifier.calls.length, 0);
  cleanup();
});

test("first attempt: a lost lease at establish time (fenced out) means no send", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const wrapped = wrap(store, { establishFirstAttempt: async () => false });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: wrapped, notifier, workerId: "W", now: new Date() });
  assert.equal(out.results[0].outcome, "first_attempt_unresolved");
  assert.equal(notifier.calls.length, 0);
  cleanup();
});

test("first attempt is never reset: retries keep the original timestamp", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const failing = new MockNotifier({ alwaysFail: true });
  const t0 = new Date();
  await processOutbox({ store, notifier: failing, workerId: "W", now: t0, leaseMs: 1000 });
  const row1 = (await store.allOutbox())[0];
  assert.equal(row1.first_attempt_at, t0.toISOString());
  const t1 = new Date(t0.getTime() + 60 * 60 * 1000);
  await processOutbox({ store, notifier: failing, workerId: "W", now: t1, leaseMs: 1000 });
  const row2 = (await store.allOutbox())[0];
  assert.equal(row2.first_attempt_at, t0.toISOString(), "first_attempt_at must never move");
  cleanup();
});

test("crash after provider acceptance, mark never lands: recovery inside the window redelivers under the same key, one effective send", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const notifier = new MockNotifier();
  const crashing = wrap(store, { markAccepted: async () => { throw new Error("process_died_before_mark"); } });
  const t0 = new Date();
  const first = await processOutbox({ store: crashing, notifier, workerId: "W1", now: t0, leaseMs: 1000 });
  assert.equal(first.results[0].outcome, "accepted_observed_unmarked");
  assert.equal(notifier.effectiveSends.length, 1, "the provider accepted before the crash");
  const t1 = new Date(t0.getTime() + 2000);
  const second = await processOutbox({ store, notifier, workerId: "W2", now: t1, leaseMs: 60000 });
  assert.equal(second.results[0].outcome, "accepted_from_observation");
  assert.equal(notifier.calls.length, 1, "the observation is marked, not resent");
  assert.equal(notifier.effectiveSends.length, 1, "same key inside the window: still one effective send");
  cleanup();
});

test("recovery beyond the horizon: no resend, escalation, even though acceptance was never recorded locally", async () => {
  const { store, cleanup } = memStore();
  const r = await submit(store, {});
  const notifier = new MockNotifier();
  const crashing = wrap(store, { markAccepted: async () => { throw new Error("process_died"); }, recordObservation: async () => { throw new Error("persistence_down"); } });
  const t0 = new Date();
  const firstRun = await processOutbox({ store: crashing, notifier, workerId: "W1", now: t0, leaseMs: 1000 });
  assert.equal(firstRun.results[0].outcome, "accepted_unrecorded_unknown", "when persistence itself fails the acceptance is surfaced as unknown, never as will-redeliver");
  const beyond = new Date(t0.getTime() + PROVIDER_WINDOW_MS + 60_000);
  const out = await processOutbox({ store, notifier, workerId: "W2", now: beyond, leaseMs: 60000 });
  assert.equal(notifier.calls.length, 1, "no second send past the horizon");
  assert.equal(out.results[0].outcome, "provider_window_expired_escalated");
  const report = await reconcile({ store, now: beyond });
  assert.ok(report.problems.some(p => p.type === "provider_window_expired" && p.receipt_id === r.body.receipt_id));
  cleanup();
});

test("safety margin: a send is not started inside the margin before the window closes", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const failing = new MockNotifier({ alwaysFail: true });
  const t0 = new Date();
  await processOutbox({ store, notifier: failing, workerId: "W", now: t0, leaseMs: 1000 });
  const succeeding = new MockNotifier();
  const insideMargin = new Date(t0.getTime() + PROVIDER_WINDOW_MS - SAFETY_MARGIN_MS + 1000);
  const out = await processOutbox({ store, notifier: succeeding, workerId: "W", now: insideMargin, leaseMs: 60000 });
  assert.equal(succeeding.calls.length, 0);
  assert.equal(out.results[0].outcome, "provider_window_expired_escalated");
  cleanup();
});

// ---------- frozen payload and 409 distinction ----------

test("payload is frozen at enqueue: a later config change does not alter what is sent under the key", async () => {
  const { store, cleanup } = memStore();
  const cfgA = { from: "A <a@example.com>", to: "ops-a@example.com", operatorBaseUrl: "https://a.example.invalid" };
  await submit(store, { notifyConfig: cfgA });
  const row = (await store.allOutbox())[0];
  assert.equal(row.payload.email.to, "ops-a@example.com");
  assert.ok(row.payload.email_hash);
  // A notifier built with different config must still send the frozen email.
  const { ResendNotifier } = await import("../src/notifier.js");
  let sentBody = null;
  const fetchFn = async (url, init) => { sentBody = JSON.parse(init.body); return { ok: true, status: 200, json: async () => ({ id: "msg_1" }) }; };
  const notifierB = new ResendNotifier({ fetchFn, apiKey: "k", from: "B <b@example.com>", to: "ops-b@example.com", operatorBaseUrl: "https://b.example.invalid" });
  const res = await notifierB.notify(row.payload, { idempotencyKey: row.outbox_id });
  assert.equal(res.accepted, true);
  assert.equal(res.providerMessageId, "msg_1");
  assert.equal(sentBody.to, "ops-a@example.com");
  assert.equal(sentBody.from, "A <a@example.com>");
  cleanup();
});

test("payload conflict at the provider (same key, different payload) escalates and is never blindly retried", async () => {
  const { store, cleanup } = memStore();
  const cfg = { from: "A <a@example.com>", to: "ops@example.com", operatorBaseUrl: "https://x.example.invalid" };
  await submit(store, { notifyConfig: cfg });
  const row = (await store.allOutbox())[0];
  const notifier = new MockNotifier();
  // Provider already saw this key with a DIFFERENT payload hash.
  notifier.seen.set(row.outbox_id, { at: Date.now(), hash: "different-hash", providerMessageId: "msg_prior" });
  const out = await processOutbox({ store, notifier, workerId: "W", now: new Date() });
  assert.equal(out.results[0].outcome, "provider_payload_conflict_escalated");
  const after = (await store.allOutbox())[0];
  assert.equal(after.status, "dead");
  assert.equal(after.last_error, "provider_idempotency_payload_conflict");
  cleanup();
});

// ---------- first-commit-wins ordering ----------

test("ordering race: a changed retry that commits first wins the key; the original then conflicts", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  let releaseOriginal;
  const gate = new Promise(r => { releaseOriginal = r; });
  const wrapped = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => {
      if (s.data.description === "Synthetic") { await gate; } // the original write is still in flight
      return store.createSubmissionWithOutbox(s, o);
    },
  });
  const originalPromise = handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.10", ipSecret: SECRET, mode: "fetch" });
  const changed = await handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key, description: "Edited while original in flight" }, ip: "203.0.113.10", ipSecret: SECRET, mode: "fetch" });
  assert.equal(changed.status, 201, "the changed payload commits first and wins the key");
  releaseOriginal();
  const original = await originalPromise;
  assert.equal(original.status, 409, "the original now conflicts against the stored changed payload");
  const rows = await store.allSubmissions();
  assert.equal(rows.length, 1);
  assert.equal(rows[0].data.description, "Edited while original in flight");
  cleanup();
});

// ---------- rate-limit cleanup ----------

test("rate limit checks never purge; cleanup is indexed, batched, and bounded per call", async () => {
  const { store, d1, cleanup } = memStore();
  const old = "2026-01-01T00:00:00.000Z";
  for (let i = 0; i < 12; i++) {
    d1.db.prepare("INSERT INTO rate_limits (bucket, window_start, count) VALUES (?, ?, 1)").run(`old-bucket-${i}`, old);
  }
  await store.rateLimitAllow("some-bucket", new Date().toISOString(), 5);
  const afterCheck = d1.db.prepare("SELECT COUNT(*) AS c FROM rate_limits WHERE window_start = ?").get(old);
  assert.equal(Number(afterCheck.c), 12, "a rate limit check must not delete anything");
  const first = await store.pruneRateLimits(old.replace("01T00", "02T00"), 5);
  assert.equal(first, 5, "each prune call is bounded by its limit");
  const second = await store.pruneRateLimits("2026-01-02T00:00:00.000Z", 5);
  const third = await store.pruneRateLimits("2026-01-02T00:00:00.000Z", 5);
  assert.equal(second + third, 7);
  cleanup();
});

// ---------- CORS ----------

function corsWorker() {
  const { store, cleanup } = memStore();
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  return { worker, store, cleanup };
}

test("CORS: preflight from an allowlisted origin succeeds with the custom header allowed; a foreign origin is refused", async () => {
  const { worker, cleanup } = corsWorker();
  const ok = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "OPTIONS",
    headers: { origin: "https://foundfromabove.com", "access-control-request-method": "POST", "access-control-request-headers": "x-intake-mode, content-type" },
  }), ENV);
  assert.equal(ok.status, 204);
  assert.equal(ok.headers.get("access-control-allow-origin"), "https://foundfromabove.com");
  assert.ok(ok.headers.get("access-control-allow-headers").includes("x-intake-mode"));
  const bad = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "OPTIONS", headers: { origin: "https://evil.example", "access-control-request-method": "POST" },
  }), ENV);
  assert.equal(bad.status, 403);
  assert.equal(bad.headers.get("access-control-allow-origin"), null);
  cleanup();
});

test("CORS: success and error responses carry the allow-origin header for allowlisted origins only", async () => {
  const { worker, cleanup } = corsWorker();
  const good = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch", origin: "https://foundfromabove.com" },
    body: new URLSearchParams({ ...SEARCH, submission_id: randomUUID() }).toString(),
  }), ENV);
  assert.equal(good.status, 201);
  assert.equal(good.headers.get("access-control-allow-origin"), "https://foundfromabove.com");
  const err = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch", origin: "https://foundfromabove.com" },
    body: new URLSearchParams({ name: "x" }).toString(),
  }), ENV);
  assert.equal(err.status, 422);
  assert.equal(err.headers.get("access-control-allow-origin"), "https://foundfromabove.com", "error responses need CORS too, or the browser hides them from the page");
  cleanup();
});

// ---------- native 422 uncertainty, end to end ----------

test("native flow: an ambiguous write followed by an invalid changed retry gets a 422 that preserves uncertainty, then the original lands", async () => {
  const { store, cleanup } = memStore();
  let release;
  const gate = new Promise(r => { release = r; });
  let firstCall = true;
  const wrapped = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => {
      if (firstCall) { firstCall = false; await gate; const e = new Error("D1_ERROR: timeout"); e.code = "storage_error"; throw e; }
      return store.createSubmissionWithOutbox(s, o);
    },
  });
  const worker = makeWorker({ storeFactory: () => wrapped, notifierFactory: () => new MockNotifier() });
  const form = await worker.fetch(new Request("https://intake.example.invalid/intake/form/search-request", { headers: { "cf-connecting-ip": "203.0.113.55" } }), ENV);
  const token = (await form.text()).match(/name="intake_token" value="([^"]+)"/)?.[1];
  assert.ok(token);
  const post = (fields) => worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body: new URLSearchParams(fields).toString(),
  }), ENV);
  const first = post({ ...SEARCH, intake_token: token });
  release();
  const firstRes = await first;
  assert.equal(firstRes.status, 503);
  const invalidRetry = await post({ ...SEARCH, intake_token: token, email: "not-an-email" });
  assert.equal(invalidRetry.status, 422);
  const page = await invalidRetry.text();
  assert.ok(page.includes("describes this attempt only"), "the 422 page must not claim nothing was saved overall");
  assert.ok(page.includes("may still be saved or may still arrive"));
  cleanup();
});

// ---------- client recovery state machine ----------

test("client recovery: reload resumes, duplicate tab does not reuse, edits require a choice, identical retries resend the snapshot", async () => {
  const stored = { key: "k1", payload: "a=1&submission_id=k1", state: "unknown", tabId: "tab-1" };
  assert.equal(decideOnLoad({ stored, ownTabId: "tab-1", occupied: false }).action, "resume_pending");
  assert.equal(decideOnLoad({ stored, ownTabId: "tab-1", occupied: true }).action, "cloned_tab");
  assert.equal(decideOnLoad({ stored: null, ownTabId: "tab-1", occupied: false }).action, "fresh");
  const identical = decideOnSubmit({ pending: stored, currentSerialized: "a=1&submission_id=k1", storageAvailable: true });
  assert.equal(identical.action, "retry_identical");
  const edited = decideOnSubmit({ pending: stored, currentSerialized: "a=2&submission_id=k1", storageAvailable: true });
  assert.equal(edited.action, "require_choice");
  assert.equal(isDefiniteOutcome(503, { error: "outcome_unknown" }), "unknown");
  assert.equal(isDefiniteOutcome(201, {}), "confirmed");
  assert.equal(isDefiniteOutcome(409, {}), "conflict_kept_original");
});

test("both staged forms carry the revision 3 recovery behavior", async () => {
  for (const name of ["request.html", "apply.html"]) {
    const html = readFileSync(join(HERE, "..", "forms", name), "utf8");
    for (const marker of ["ffa_v2_pending_", "BroadcastChannel", "ffa-retry-orig", "ffa-own", "whichever version is stored first wins", "could not keep your reference"]) {
      assert.ok(html.includes(marker), `${name} is missing: ${marker}`);
    }
  }
});
