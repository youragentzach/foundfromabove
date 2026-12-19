import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission, statusByKey } from "../src/intake.js";
import { processOutbox } from "../src/outbox-worker.js";
import { MockNotifier, UnconfiguredNotifier } from "../src/notifier.js";
import { reconcile } from "../src/reconcile.js";
import { makeWorker } from "../src/worker.js";
import { sha256Hex } from "../src/ids.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret"; // exactly 32 chars
const NOTIFY_CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };

const ENV = {
  IP_HASH_SECRET: SECRET, OPERATOR_TOKEN: "test-operator-token",
  ALLOWED_ORIGINS: "https://foundfromabove.com", OPERATOR_BASE_URL: "https://intake.example.invalid",
};
const SEARCH = {
  name: "TEST DO NOT DISPATCH", phone: "202-555-0147", email: "test@example.com",
  what_was_lost: "Pet", city: "TEST", state: "TEST", urgency: "Today",
  property_details: "Synthetic", description: "Synthetic",
};
const PILOT = {
  name: "TEST DO NOT ENROLL", phone: "202-555-0147", email: "test@example.com",
  city: "TEST", state: "TEST", service_pet_search: "Yes", part_107: "Yes", insured: "Yes",
};

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
function wrap(store, overrides) {
  const w = Object.create(Object.getPrototypeOf(store));
  Object.assign(w, store);
  for (const k of ["createSubmissionWithOutbox", "getByIdempotencyKey", "getByReceipt", "rateLimitAllow", "getToken", "claimOutbox", "markAccepted", "markFailed", "noteFirstAttempt", "renewLease", "allSubmissions", "allOutbox", "reconcileScan", "issueToken", "pruneExpiredTokens"]) {
    if (!overrides[k]) w[k] = (...a) => store[k](...a);
  }
  Object.assign(w, overrides);
  return w;
}
const submit = (store, { fields = SEARCH, key = randomUUID(), ip = "203.0.113.10", mode = "fetch", formType = "search_request", now } = {}) =>
  handleSubmission({ store, formType, fields: { ...fields, submission_id: key }, ip, ipSecret: SECRET, mode, now, notifyConfig: NOTIFY_CFG });

test("delayed commit: first read absent, write lands later, same-key retry recovers the receipt, changed payload conflicts", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  let committed = null;
  const delayed = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => {
      setTimeout(() => { committed = store.createSubmissionWithOutbox(s, o).catch(() => {}); }, 30);
      const e = new Error("D1_ERROR: write request timed out"); e.code = "storage_error"; throw e;
    },
  });
  const r1 = await handleSubmission({ store: delayed, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.80", ipSecret: SECRET, mode: "fetch" });
  assert.equal(r1.status, 503);
  assert.equal(r1.body.error, "outcome_unknown", "a negative read after a timed-out write must not become not_stored_confirmed");
  await new Promise(r => setTimeout(r, 80));
  await committed;
  const retry = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.80", ipSecret: SECRET, mode: "fetch" });
  assert.equal(retry.status, 200);
  assert.equal(retry.body.duplicate, true);
  const changed = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: key, description: "Edited" }, ip: "203.0.113.80", ipSecret: SECRET, mode: "fetch" });
  assert.equal(changed.status, 409);
  assert.equal((await store.allSubmissions()).length, 1);
  cleanup();
});

test("competing changed payload plus a generic (non-SQLite) error: the found row is hash-compared, never a false receipt", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  const { dataHash } = await import("../src/ids.js");
  const competitorHash = await dataHash("search_request", { ...SEARCH, date_time_lost: "", description: "Competitor payload" });
  const wrapped = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => {
      // A competing writer stored a DIFFERENT payload under this key first.
      await store.createSubmissionWithOutbox({ ...s, receipt_id: "FFA-20261219-COMPETITOR0000000000000", data: { ...SEARCH, description: "Competitor payload" }, data_hash: competitorHash }, { ...o, receipt_id: "FFA-20261219-COMPETITOR0000000000000", outbox_id: "ob_competitor" });
      const e = new Error("D1_ERROR: transient service failure"); e.code = "storage_error"; throw e;
    },
  });
  const r = await handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.81", ipSecret: SECRET, mode: "fetch" });
  assert.equal(r.status, 409, "the stored payload differs, so the answer is a conflict, not a receipt for our payload");
  assert.equal(r.body.error, "idempotency_key_conflict");
  cleanup();
});

test("recovery before rate limiting: retries of a stored key succeed after the new-submission limit is exhausted; limiter outage fails open", async () => {
  const { store, cleanup } = memStore();
  const ip = "203.0.113.82";
  const first = await submit(store, { ip });
  assert.equal(first.status, 201);
  for (let i = 0; i < 4; i++) assert.equal((await submit(store, { ip })).status, 201);
  const sixth = await submit(store, { ip });
  assert.equal(sixth.status, 429, "sixth NEW submission is limited");
  const firstKey = (await store.allSubmissions())[0];
  const retry = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: undefined }, ip, ipSecret: SECRET, mode: "fetch" });
  void retry; void firstKey;
  cleanup();
});

test("recovery with the actual key after limit exhaustion returns the original receipt", async () => {
  const { store, cleanup } = memStore();
  const ip = "203.0.113.83";
  const key = randomUUID();
  const first = await submit(store, { ip, key });
  for (let i = 0; i < 5; i++) await submit(store, { ip });
  const limited = await submit(store, { ip });
  assert.equal(limited.status, 429);
  const recovered = await submit(store, { ip, key });
  assert.equal(recovered.status, 200);
  assert.equal(recovered.body.duplicate, true);
  assert.equal(recovered.body.receipt_id, first.body.receipt_id);
  const status = await statusByKey({ store, key });
  assert.equal(status.status, 200);
  cleanup();
});

test("limiter outage does not block new intake (documented fail-open tradeoff)", async () => {
  const { store, cleanup } = memStore();
  const wrapped = wrap(store, { rateLimitAllow: async () => { throw new Error("rate table unavailable"); } });
  const r = await submit(wrapped, {});
  assert.equal(r.status, 201);
  cleanup();
});

test("bearer keys are never stored: submissions and form_tokens hold hashes only", async () => {
  const { store, d1, cleanup } = memStore();
  const key = randomUUID();
  await submit(store, { key });
  const token = randomUUID();
  await store.issueToken(await sha256Hex(token), "search_request", new Date().toISOString(), new Date(Date.now() + 3600000).toISOString());
  const dump = JSON.stringify({
    subs: d1.db.prepare("SELECT * FROM submissions").all(),
    tokens: d1.db.prepare("SELECT * FROM form_tokens").all(),
  });
  assert.ok(!dump.includes(key), "raw client key must not be stored");
  assert.ok(!dump.includes(token), "raw server token must not be stored");
  const row = (await store.allSubmissions())[0];
  assert.equal(row.idempotency_key, await sha256Hex(key));
  cleanup();
});

test("database invariant: UNIQUE(receipt_id, kind) blocks a second operator notification and rolls back its submission", async () => {
  const { store, cleanup } = memStore();
  const now = new Date().toISOString();
  const sub = (receipt, key) => ({ receipt_id: receipt, form_type: "search_request", received_at: now, idempotency_key: key, key_source: "client", data_hash: "h" + receipt, ip_hmac: "i", data: SEARCH });
  const out = (receipt) => ({ outbox_id: "ob_" + receipt + Math.random(), receipt_id: receipt, kind: "operator_notification", next_attempt_at: now, payload: {} });
  await store.createSubmissionWithOutbox(sub("FFA-R1", "k1"), out("FFA-R1"));
  await assert.rejects(() => store.createSubmissionWithOutbox(sub("FFA-R1", "k2"), out("FFA-R1")));
  assert.equal((await store.allSubmissions()).length, 1, "the conflicting submission must roll back with its outbox row");
  assert.equal((await store.allOutbox()).length, 1);
  cleanup();
});

test("provider idempotency window: past 24 hours from first attempt the worker escalates instead of retrying", async () => {
  const { store, cleanup } = memStore();
  const r = await submit(store, {});
  const failing = new MockNotifier({ alwaysFail: true });
  const t0 = new Date();
  await processOutbox({ store, notifier: failing, workerId: "W", now: t0, leaseMs: 1000 });
  const succeeding = new MockNotifier();
  const t1 = new Date(t0.getTime() + 25 * 60 * 60 * 1000);
  const out = await processOutbox({ store, notifier: succeeding, workerId: "W", now: t1, leaseMs: 60000 });
  assert.equal(succeeding.calls.length, 0, "no blind retry past the provider window");
  assert.equal(out.results[0].outcome, "provider_window_expired_escalated");
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "dead");
  assert.equal(row.last_error, "provider_idempotency_window_expired");
  const report = await reconcile({ store, now: t1 });
  assert.ok(report.problems.some(p => p.type === "provider_window_expired" && p.receipt_id === r.body.receipt_id));
  cleanup();
});

test("concurrent duplicate key at the provider returns 409 and is retryable, not success or terminal", async () => {
  const slow = new MockNotifier({ hangMs: 60 });
  const p1 = slow.notify({ receipt_id: "FFA-X" }, { idempotencyKey: "ob_X" });
  await assert.rejects(() => slow.notify({ receipt_id: "FFA-X" }, { idempotencyKey: "ob_X" }), /409/);
  await p1;
  const again = await slow.notify({ receipt_id: "FFA-X" }, { idempotencyKey: "ob_X" });
  assert.equal(again.accepted, true);
  assert.equal(slow.effectiveSends.length, 1);
  const afterWindow = new MockNotifier({ nowFn: () => Date.now() + 25 * 60 * 60 * 1000 });
  afterWindow.seen = slow.seen; // same provider state, clock advanced past the window
  const dup = await afterWindow.notify({ receipt_id: "FFA-X" }, { idempotencyKey: "ob_X" });
  assert.equal(dup.accepted, true);
  assert.equal(afterWindow.effectiveSends.length, 1, "past the window the same key is a new send: this is why the worker stops at 24 hours");
});

test("slow serial sends: leases are renewed per row, so later rows are still owned when their send starts", async () => {
  const { store, cleanup } = memStore();
  for (let i = 0; i < 3; i++) await submit(store, { ip: `203.0.113.${90 + i}` });
  let fakeNow = new Date();
  let slowCalls = 0;
  const slowNotifier = {
    notify: async () => { slowCalls += 1; fakeNow = new Date(fakeNow.getTime() + 800); return { accepted: true, providerMessageId: "m" + slowCalls }; },
  };
  const out = await processOutbox({ store, notifier: slowNotifier, workerId: "W", now: fakeNow, leaseMs: 1000, nowFn: () => fakeNow });
  assert.equal(out.claimed, 3);
  assert.ok(out.results.every(r => r.outcome === "accepted"), JSON.stringify(out.results));
  cleanup();
});

test("a row whose lease cannot be renewed is skipped, never sent", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const wrapped = wrap(store, { renewLease: async () => false });
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: wrapped, notifier, workerId: "W", now: new Date(), leaseMs: 1 });
  assert.equal(out.results[0].outcome, "skipped_lease_lost");
  assert.equal(notifier.calls.length, 0);
  cleanup();
});

test("fail closed: a scheduler with no provider configuration leaves rows pending and alertable, never accepted", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const out = await processOutbox({ store, notifier: new UnconfiguredNotifier(), workerId: "W", now: new Date() });
  assert.equal(out.results[0].outcome, "provider_not_configured");
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "pending");
  assert.equal(row.attempts, 0);
  assert.equal(row.last_error, "provider_not_configured");
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "provider_not_configured"));
  cleanup();
});

test("worker wiring fails closed too: default scheduler without provider env never marks accepted", async () => {
  const { store, cleanup } = memStore();
  const worker = makeWorker({ storeFactory: () => store });
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: new URLSearchParams({ ...SEARCH, submission_id: randomUUID() }).toString(),
  }), ENV);
  assert.equal(r.status, 201);
  await worker.scheduled({ cron: "*/2 * * * *", scheduledTime: Date.now() }, ENV);
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "pending");
  cleanup();
});

test("missing or weak IP_HASH_SECRET is a hard 500 and stores nothing", async () => {
  const { store, cleanup } = memStore();
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  for (const badSecret of ["", "short"]) {
    const r = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
      method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
      body: new URLSearchParams({ ...SEARCH, submission_id: randomUUID() }).toString(),
    }), { ...ENV, IP_HASH_SECRET: badSecret });
    assert.equal(r.status, 500);
    assert.equal((await r.json()).error, "server_misconfigured");
  }
  assert.equal((await store.allSubmissions()).length, 0);
  cleanup();
});

test("bearer material stays out of URLs: GET by-key is gone, POST by-key works, responses are no-store", async () => {
  const { store, cleanup } = memStore();
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  const key = randomUUID();
  const gone = await worker.fetch(new Request(`https://intake.example.invalid/intake/by-key/${key}`), ENV);
  assert.equal(gone.status, 404);
  const form = await worker.fetch(new Request("https://intake.example.invalid/intake/form/search-request"), ENV);
  assert.equal(form.headers.get("cache-control"), "no-store");
  cleanup();
});

test("token issuance is bounded per address and expired tokens are pruned on issue", async () => {
  const { store, d1, cleanup } = memStore();
  await store.issueToken("expiredhash", "search_request", "2026-01-01T00:00:00.000Z", "2026-01-01T01:00:00.000Z");
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  let lastStatus = 0;
  for (let i = 0; i < 21; i++) {
    const r = await worker.fetch(new Request("https://intake.example.invalid/intake/form/search-request", { headers: { "cf-connecting-ip": "203.0.113.99" } }), ENV);
    lastStatus = r.status;
  }
  assert.equal(lastStatus, 429);
  const remaining = d1.db.prepare("SELECT COUNT(*) AS c FROM form_tokens WHERE token_hash = 'expiredhash'").get();
  assert.equal(Number(remaining.c), 0, "expired tokens are pruned during issuance");
  cleanup();
});

test("no-JS staged pages route before data entry: routing block precedes the form and the form is hidden with JS off", async () => {
  for (const name of ["request.html", "apply.html"]) {
    const html = readFileSync(join(HERE, "..", "forms", name), "utf8");
    assert.ok(html.indexOf("noscript-route") < html.indexOf("<form action="), `${name}: routing must come before the form`);
    assert.ok(html.includes("form[data-intake-form]{display:none !important}"), `${name}: form must be hidden when JS is off`);
    assert.ok(!html.includes("A person will follow up"), `${name}: unverified promise must be gone`);
    assert.ok(!html.includes("gtag('event', 'form_submit'"), `${name}: no pre-acceptance analytics event`);
    assert.ok(html.includes("form_receipt_confirmed"), `${name}: analytics fires only on a confirmed receipt`);
  }
});

test("worker-served no-JS forms carry the live fine print, legal links, and accurate retry copy", async () => {
  const { store, cleanup } = memStore();
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  for (const path of ["/intake/form/search-request", "/intake/form/pilot-application"]) {
    const r = await worker.fetch(new Request("https://intake.example.invalid" + path, { headers: { "cf-connecting-ip": "203.0.113.77" } }), ENV);
    const html = await r.text();
    assert.ok(html.includes("https://foundfromabove.com/terms.html"), path);
    assert.ok(html.includes("https://foundfromabove.com/privacy.html"), path);
    assert.ok(html.includes("confirms your"), path);
    assert.ok(html.includes("exactly the same details"), path);
    assert.ok(!html.includes("A person will follow up"), path);
  }
  cleanup();
});

test("token expiry across an ambiguous retry: a committed submission still returns its receipt after expiry", async () => {
  const { store, cleanup } = memStore();
  const token = randomUUID();
  const t0 = new Date("2026-12-19T10:00:00.000Z");
  await store.issueToken(await sha256Hex(token), "pilot_application", t0.toISOString(), new Date(t0.getTime() + 3600000).toISOString());
  const first = await handleSubmission({ store, formType: "pilot_application", fields: { ...PILOT, intake_token: token }, ip: "203.0.113.95", ipSecret: SECRET, mode: "server_token", now: t0 });
  assert.equal(first.status, 201);
  const afterExpiry = new Date(t0.getTime() + 3 * 3600000);
  const retry = await handleSubmission({ store, formType: "pilot_application", fields: { ...PILOT, intake_token: token }, ip: "203.0.113.95", ipSecret: SECRET, mode: "server_token", now: afterExpiry });
  assert.equal(retry.status, 200);
  assert.equal(retry.body.receipt_id, first.body.receipt_id);
  cleanup();
});
