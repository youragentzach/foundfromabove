import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission, statusByKey } from "../src/intake.js";
import { processOutbox, MAX_ATTEMPTS } from "../src/outbox-worker.js";
import { MockNotifier } from "../src/notifier.js";
import { reconcile } from "../src/reconcile.js";
import { makeWorker } from "../src/worker.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const IP_SECRET = "test-ip-secret-not-a-real-secret";
const NOTIFY_CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };


const SEARCH = {
  name: "TEST DO NOT DISPATCH", phone: "202-555-0147", email: "test@example.com",
  what_was_lost: "Pet", city: "TEST", state: "TEST",
  date_time_lost: "2026-12-19T08:00", urgency: "Today",
  property_details: "Synthetic", description: "Synthetic",
};
const PILOT = {
  name: "TEST DO NOT ENROLL", phone: "202-555-0147", email: "test@example.com",
  business_name: "Test Drones LLC", city: "TEST", state: "TEST",
  service_radius_miles: "60", service_deer_recovery: "Yes", service_pet_search: "Yes",
  aircraft_and_thermal_camera: "DJI Matrice 4T", part_107: "Yes", insured: "Yes",
  typical_pricing: "$350", website_or_social: "https://example.com", anything_else: "Synthetic",
};

function fileStore() {
  const dir = mkdtempSync(join(tmpdir(), "ffa-v2-"));
  const path = join(dir, "test.db");
  const d1 = new SqliteD1(path);
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, path, cleanup: () => { try { d1.close(); } catch {} rmSync(dir, { recursive: true, force: true }); } };
}
function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
async function submit(store, { formType = "search_request", fields = SEARCH, key = randomUUID(), ip = "203.0.113.10", mode = "fetch", now } = {}) {
  return handleSubmission({ store, formType, fields: { ...fields, submission_id: key }, ip, ipSecret: IP_SECRET, mode, now, notifyConfig: NOTIFY_CFG });
}

test("happy path on a real transactional store: both forms, 128-bit receipt IDs", async () => {
  const { store, cleanup } = memStore();
  const a = await submit(store, {});
  assert.equal(a.status, 201);
  assert.match(a.body.receipt_id, /^FFA-\d{8}-[0-9A-Z]{26}$/);
  const b = await submit(store, { formType: "pilot_application", fields: PILOT });
  assert.equal(b.status, 201);
  const row = await store.getByReceipt(b.body.receipt_id);
  assert.equal(row.data.service_deer_recovery, "Yes");
  assert.equal(row.data.service_pet_search, "Yes");
  assert.equal(row.data.service_livestock_recovery, null);
  assert.equal(row.data.service_herd_survey, null);
  assert.equal((await store.allOutbox()).length, 2);
  cleanup();
});

test("commit/rollback: a failing outbox insert rolls back the submission too", async () => {
  const { store, cleanup } = memStore();
  const now = new Date().toISOString();
  await assert.rejects(() => store.createSubmissionWithOutbox(
    { receipt_id: "FFA-TEST-ROLLBACK", form_type: "search_request", received_at: now, idempotency_key: randomUUID(), key_source: "client", data_hash: "x", ip_hmac: "y", data: SEARCH },
    { outbox_id: "ob_bad", receipt_id: "FFA-NONEXISTENT-PARENT", kind: "operator_notification", next_attempt_at: now, payload: {} },
  ));
  assert.equal((await store.allSubmissions()).length, 0, "submission must roll back with the outbox row");
  cleanup();
});

test("identical payloads under different keys are both stored (no content dedupe)", async () => {
  const { store, cleanup } = memStore();
  const a = await submit(store, {});
  const b = await submit(store, {});
  assert.equal(a.status, 201); assert.equal(b.status, 201);
  assert.notEqual(a.body.receipt_id, b.body.receipt_id);
  assert.equal((await store.allSubmissions()).length, 2);
  cleanup();
});

test("conflict: same key with different data is 409 and the original is untouched", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  const a = await submit(store, { key });
  const b = await submit(store, { key, fields: { ...SEARCH, description: "Edited after timeout" } });
  assert.equal(b.status, 409);
  assert.equal(b.body.error, "idempotency_key_conflict");
  const row = await store.getByReceipt(a.body.receipt_id);
  assert.equal(row.data.description, "Synthetic");
  assert.equal((await store.allSubmissions()).length, 1);
  cleanup();
});

test("lost response after commit: read-back returns the real receipt, no false loss", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  const wrapped = Object.create(Object.getPrototypeOf(store));
  Object.assign(wrapped, store);
  let thrown = false;
  wrapped.createSubmissionWithOutbox = async (s, o) => {
    const r = await store.createSubmissionWithOutbox(s, o); // commit lands
    if (!thrown) { thrown = true; throw new Error("response_lost_after_commit"); }
    return r;
  };
  wrapped.getByIdempotencyKey = k => store.getByIdempotencyKey(k);
  wrapped.rateLimitAllow = (...a) => store.rateLimitAllow(...a);
  const r = await handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.30", ipSecret: IP_SECRET, mode: "fetch" });
  assert.equal(r.status, 201);
  assert.equal(r.body.recovered_after_error, true);
  assert.ok(r.body.receipt_id);
  assert.equal((await store.allSubmissions()).length, 1);
  cleanup();
});

test("proven rollback only: a store-verified rollback yields not_stored_confirmed; a negative read alone never does", async () => {
  const { store, cleanup } = memStore();
  const wrapped = Object.create(Object.getPrototypeOf(store));
  Object.assign(wrapped, store);
  wrapped.createSubmissionWithOutbox = async () => { const e = new Error("transaction_rolled_back"); e.code = "rolled_back_proven"; throw e; };
  wrapped.getByIdempotencyKey = k => store.getByIdempotencyKey(k);
  wrapped.rateLimitAllow = (...a) => store.rateLimitAllow(...a);
  const r = await handleSubmission({ store: wrapped, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip: "203.0.113.31", ipSecret: IP_SECRET, mode: "fetch" });
  assert.equal(r.status, 503);
  assert.equal(r.body.error, "not_stored_confirmed");
  assert.equal(r.body.receipt_id, undefined);
  cleanup();
});

test("unavailable store: outcome is outcome_unknown, never a definite loss, and by-key check is offered", async () => {
  const down = {
    rateLimitAllow: async () => true,
    getByIdempotencyKey: async () => { throw new Error("d1_unavailable"); },
    createSubmissionWithOutbox: async () => { throw new Error("d1_unavailable"); },
    getToken: async () => { throw new Error("d1_unavailable"); },
  };
  const key = randomUUID();
  const r = await handleSubmission({ store: down, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.32", ipSecret: IP_SECRET, mode: "fetch" });
  assert.equal(r.status, 503);
  assert.equal(r.body.error, "outcome_unknown");
  assert.equal(r.body.check_by_key, true); // the key itself is never echoed into a URL or body by the server
  assert.equal(r.body.receipt_id, undefined);
  cleanupNote();
  function cleanupNote() {}
});

test("two store connections, sequential claims: batches are disjoint (this is NOT a platform concurrency proof; real multi-worker D1 behavior is a cutover blocker)", async () => {
  const { store, d1, path, cleanup } = fileStore();
  for (let i = 0; i < 6; i++) await submit(store, { ip: `203.0.113.${40 + i}` });
  const storeB = new D1Store(new SqliteD1(path));
  const notifier = new MockNotifier();
  const now = new Date();
  const claimA = await store.claimOutbox({ workerId: "worker-A", nowIso: now.toISOString(), leaseExpiresIso: new Date(now.getTime() + 60000).toISOString(), limit: 4 });
  const claimB = await storeB.claimOutbox({ workerId: "worker-B", nowIso: now.toISOString(), leaseExpiresIso: new Date(now.getTime() + 60000).toISOString(), limit: 4 });
  const idsA = new Set(claimA.map(r => r.outbox_id));
  assert.ok(claimB.every(r => !idsA.has(r.outbox_id)), "claims must be disjoint");
  assert.equal(claimA.length + claimB.length, 6);
  void notifier; void d1;
  cleanup();
});

test("lease expiry and fencing: a stale worker cannot mark a row another worker reclaimed", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const t0 = new Date();
  const claim1 = await store.claimOutbox({ workerId: "A", nowIso: t0.toISOString(), leaseExpiresIso: new Date(t0.getTime() + 1000).toISOString(), limit: 1 });
  assert.equal(claim1.length, 1);
  const epoch1 = claim1[0].lease_epoch;
  const t1 = new Date(t0.getTime() + 2000); // lease expired
  const claim2 = await store.claimOutbox({ workerId: "B", nowIso: t1.toISOString(), leaseExpiresIso: new Date(t1.getTime() + 60000).toISOString(), limit: 1 });
  assert.equal(claim2.length, 1, "expired lease must be reclaimable");
  assert.ok(claim2[0].lease_epoch > epoch1, "fencing epoch must increase");
  const staleMark = await store.markAccepted(claim1[0].outbox_id, "A", epoch1, t1.toISOString(), "mock_1");
  assert.equal(staleMark, false, "stale owner's mark must be fenced out");
  const goodMark = await store.markAccepted(claim2[0].outbox_id, "B", claim2[0].lease_epoch, t1.toISOString(), "mock_1");
  assert.equal(goodMark, true);
  cleanup();
});

test("provider success with mark failure: the acceptance is preserved as an observation and marked from it, no resend needed", async () => {
  const { store, cleanup } = memStore();
  await submit(store, {});
  const notifier = new MockNotifier();
  const wrapped = Object.create(Object.getPrototypeOf(store));
  Object.assign(wrapped, store);
  let markAttempts = 0;
  wrapped.claimOutbox = (...a) => store.claimOutbox(...a);
  wrapped.markAccepted = async (...a) => { markAttempts += 1; if (markAttempts === 1) throw new Error("db_write_failed_after_send"); return store.markAccepted(...a); };
  wrapped.markFailed = (...a) => store.markFailed(...a);
  const t0 = new Date();
  const first = await processOutbox({ store: wrapped, notifier, workerId: "W1", now: t0, leaseMs: 1000 });
  assert.equal(first.results[0].outcome, "accepted_observed_unmarked");
  const later = new Date(t0.getTime() + 2000);
  const second = await processOutbox({ store: wrapped, notifier, workerId: "W2", now: later, leaseMs: 60000 });
  assert.equal(second.results[0].outcome, "accepted_from_observation");
  assert.equal(notifier.calls.length, 1, "durable observation evidence means no second provider call is needed");
  assert.equal(notifier.effectiveSends.length, 1, "same idempotency key inside the window means one effective send");
  cleanup();
});

test("provider quota failure: backoff, terminal dead state, and reconciliation flags it", async () => {
  const { store, cleanup } = memStore();
  const r = await submit(store, {});
  const quota = { notify: async () => { const e = new Error("provider_http_429"); e.status = 429; throw e; } };
  let now = new Date();
  for (let i = 0; i < MAX_ATTEMPTS; i++) {
    await processOutbox({ store, notifier: quota, workerId: "W", now, leaseMs: 1000 });
    now = new Date(now.getTime() + 5 * 60 * 60 * 1000);
  }
  const outbox = await store.allOutbox();
  assert.equal(outbox[0].status, "dead");
  assert.equal(outbox[0].attempts, MAX_ATTEMPTS);
  const report = await reconcile({ store, now });
  assert.ok(report.problems.some(p => p.type === "notification_dead" && p.receipt_id === r.body.receipt_id));
  cleanup();
});

test("acknowledgement is never delayed by notification: submission returns before any notify call", async () => {
  const { store, cleanup } = memStore();
  const r = await submit(store, {});
  assert.equal(r.status, 201);
  const outbox = await store.allOutbox();
  assert.equal(outbox[0].status, "pending", "notification must still be queued, not sent inline");
  cleanup();
});

test("rate limiting is HMAC based and no raw IP is persisted anywhere", async () => {
  const { store, d1, cleanup } = memStore();
  let last;
  for (let i = 0; i < 6; i++) last = await submit(store, { ip: "203.0.113.99" });
  assert.equal(last.status, 429);
  const tables = ["submissions", "rate_limits", "notification_outbox", "form_tokens"];
  for (const t of tables) {
    const rows = d1.db.prepare(`SELECT * FROM ${t}`).all();
    assert.ok(!JSON.stringify(rows).includes("203.0.113.99"), `raw IP leaked into ${t}`);
  }
  cleanup();
});

test("server token pathway at handler level: expired and wrong-form tokens are refused", async () => {
  const { store, cleanup } = memStore();
  const { sha256Hex } = await import("../src/ids.js");
  const expired = randomUUID();
  await store.issueToken(await sha256Hex(expired), "search_request", "2026-12-19T00:00:00.000Z", "2026-12-19T01:00:00.000Z");
  const r1 = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, intake_token: expired }, ip: "203.0.113.50", ipSecret: IP_SECRET, mode: "server_token", now: new Date("2026-12-19T02:00:00.000Z") });
  assert.equal(r1.status, 410);
  assert.equal(r1.body.error, "intake_token_expired_outcome_unknown");
  assert.equal(r1.body.check_by_key, true);
  const wrongForm = randomUUID();
  await store.issueToken(await sha256Hex(wrongForm), "pilot_application", "2026-12-19T00:00:00.000Z", "2026-12-19T23:00:00.000Z");
  const r2 = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, intake_token: wrongForm }, ip: "203.0.113.51", ipSecret: IP_SECRET, mode: "server_token", now: new Date("2026-12-19T02:00:00.000Z") });
  assert.equal(r2.status, 400);
  assert.equal(r2.body.error, "intake_token_invalid");
  assert.equal((await store.allSubmissions()).length, 0);
  cleanup();
});
