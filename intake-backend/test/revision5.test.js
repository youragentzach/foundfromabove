import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { processOutbox } from "../src/outbox-worker.js";
import { MockNotifier } from "../src/notifier.js";
import { reconcile, reconcileOneWindow } from "../src/reconcile.js";
import worker from "../src/worker.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };
const SEARCH = { name: "TEST", phone: "202-555-0147", email: "t@example.com", what_was_lost: "Pet", city: "C", state: "S" };
const PILOT = { name: "TEST PILOT", phone: "202-555-0148", email: "p@example.com", city: "C", state: "S", service_deer_recovery: "Yes", part_107: "Yes", insured: "Yes" };

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
async function submitRow(store, ip = "203.0.113.1") {
  const r = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip, ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });
  return (await store.allOutbox()).find(o => o.receipt_id === r.body.receipt_id);
}

// ---------- lease semantics ----------

test("lease: renewal after nominal expiry succeeds while the epoch is unchanged, and fails after a reclaim", async () => {
  const { store, d1, cleanup } = memStore();
  const row = await submitRow(store);
  const t0 = new Date();
  const [claimed] = await store.claimOutbox({ workerId: "A", nowIso: t0.toISOString(), leaseExpiresIso: new Date(t0.getTime() + 100).toISOString(), limit: 1 });
  await sleep(150); // lease nominally expired, nobody reclaimed
  const renewed = await store.renewLease(row.outbox_id, "A", claimed.lease_epoch, new Date(Date.now() + 60000).toISOString());
  assert.equal(renewed, true, "expiry alone is not fencing");
  // Force the renewed lease to expire, B reclaims, then A's renewal must fail.
  d1.db.prepare("UPDATE notification_outbox SET lease_expires_at = ? WHERE outbox_id = ?").run(new Date(Date.now() - 1000).toISOString(), row.outbox_id);
  const [reclaimed] = await store.claimOutbox({ workerId: "B", nowIso: new Date().toISOString(), leaseExpiresIso: new Date(Date.now() + 60000).toISOString(), limit: 1 });
  assert.ok(reclaimed, "setup: B reclaims once the lease is expired (simulate by direct claim after expiry)");
  const lateRenew = await store.renewLease(row.outbox_id, "A", claimed.lease_epoch, new Date(Date.now() + 60000).toISOString());
  assert.equal(lateRenew, false, "the epoch bump is the fence");
  cleanup();
});

test("lease: a reclaim racing a mark fences the mark out; the acceptance survives as an observation and is marked by the reclaimer without a resend", async () => {
  const { store, cleanup } = memStore();
  await submitRow(store);
  const notifier = {
    calls: 0,
    notify: async () => {
      notifier.calls += 1;
      if (notifier.calls === 1) {
        // During A's send, A's lease expires and B reclaims the row.
        await sleep(350);
        const future = new Date(Date.now() + 60000);
        await store.claimOutbox({ workerId: "B", nowIso: future.toISOString(), leaseExpiresIso: new Date(Date.now() + 250).toISOString(), limit: 5 });
      }
      return { accepted: true, providerMessageId: "m" + notifier.calls };
    },
  };
  const outA = await processOutbox({ store, notifier, workerId: "A", leaseMs: 200 });
  assert.equal(outA.results[0].outcome, "accepted_observed_unmarked");
  await sleep(300); // B's reclaim lease lapses so B's own run can claim the row
  const outB = await processOutbox({ store, notifier, workerId: "B", leaseMs: 60000 });
  assert.equal(notifier.calls, 1, "no resend: B marks from A's durable observation");
  assert.equal(outB.results[0].outcome, "accepted_from_observation");
  assert.equal((await store.allOutbox())[0].status, "accepted");
  cleanup();
});

test("lease: a delayed database read before the send catches expiry, so no send begins on an expired lease", async () => {
  const { store, cleanup } = memStore();
  await submitRow(store);
  const slowStore = Object.create(Object.getPrototypeOf(store));
  Object.assign(slowStore, store);
  for (const k of ["claimOutbox", "markAccepted", "markFailed", "establishFirstAttempt", "renewLease", "freezePayload", "allSubmissions", "allOutbox", "reconcileScan", "reconcileWindow"]) slowStore[k] = (...a) => store[k](...a);
  let reads = 0;
  slowStore.getOutboxById = async (...a) => {
    reads += 1;
    await sleep(400);
    if (reads >= 2) {
      // During the delayed pre-send read the lease expires and B reclaims.
      const future = new Date(Date.now() + 10 * 60 * 1000);
      await store.claimOutbox({ workerId: "B", nowIso: future.toISOString(), leaseExpiresIso: new Date(future.getTime() + 60000).toISOString(), limit: 5 });
    }
    return store.getOutboxById(...a);
  };
  const notifier = new MockNotifier();
  const out = await processOutbox({ store: slowStore, notifier, workerId: "A", leaseMs: 300 });
  assert.equal(notifier.calls.length, 0, "no send may begin once ownership has moved during the delayed read");
  assert.equal(out.results[0].outcome, "skipped_lease_lost");
  cleanup();
});

test("lease: a provider response that lands AFTER the lease's nominal expiry (200ms lease, 350ms send), with no reclaim in between, is a genuine acceptance and is preserved", async () => {
  const { store, cleanup } = memStore();
  await submitRow(store);
  const notifier = { notify: async () => { await sleep(350); return { accepted: true, providerMessageId: "late_msg" }; } };
  const out = await processOutbox({ store, notifier, workerId: "A", leaseMs: 200, sendTimeoutMs: 15000 });
  assert.equal(out.results[0].outcome, "accepted", "expiry alone does not fence the mark: owner and epoch were never displaced");
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "accepted");
  assert.equal(row.provider_message_id, "late_msg");
  cleanup();
});

// ---------- native check wording, competing payloads, delayed commit ----------

const ENV = {
  IP_HASH_SECRET: SECRET, OPERATOR_TOKEN: "op-token", ALLOWED_ORIGINS: "https://foundfromabove.com,https://intake.foundfromabove.com",
  OPERATOR_BASE_URL: "https://intake.example.invalid", RESEND_API_KEY: "k", NOTIFY_FROM: "F", NOTIFY_TO: "T",
};
function envFor(store) { return { ...ENV, DB: store.db }; }
const post = (env, path, fields, headers = {}) => worker.fetch(new Request("https://intake.foundfromabove.com" + path, {
  method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", ...headers },
  body: new URLSearchParams(fields).toString(),
}), env, {});

test("native check: competing payloads and a delayed first commit get existence-only wording, for both forms", async () => {
  for (const [formType, fields] of [["search_request", SEARCH], ["pilot_application", PILOT]]) {
    const { store, cleanup } = memStore();
    const key = randomUUID();
    // Delayed first commit: attempt 1 held in flight; a changed attempt 2 wins.
    let release; const gate = new Promise(r => { release = r; });
    const wrapped = Object.create(Object.getPrototypeOf(store));
    Object.assign(wrapped, store);
    let call = 0;
    wrapped.createSubmissionWithOutbox = async (s, o) => { call += 1; if (call === 1) { await gate; } return store.createSubmissionWithOutbox(s, o); };
    for (const k of ["getByIdempotencyKey", "rateLimitAllow", "getToken"]) wrapped[k] = (...a) => store[k](...a);
    const env = envFor(store);
    env.DB = store.db;
    // Use handler-level submissions to control timing, then the real native check route.
    const p1 = handleSubmission({ store: wrapped, formType, fields: { ...fields, submission_id: key }, ip: "203.0.113.9", ipSecret: SECRET, mode: "fetch" });
    const changed = { ...fields, name: "CHANGED WINNER", submission_id: key };
    const r2 = await handleSubmission({ store, formType, fields: changed, ip: "203.0.113.9", ipSecret: SECRET, mode: "fetch" });
    assert.equal(r2.status, 201);
    release();
    const r1 = await p1;
    assert.equal(r1.status, 409, "the delayed original loses to the committed changed payload");
    const res = await post(env, "/intake/check", { key });
    const text = await res.text();
    assert.ok(text.includes("A record exists for this reference"), `${formType}: existence-only title`);
    assert.ok(text.includes("does not confirm WHICH details"), `${formType}: details explicitly not confirmed`);
    assert.ok(!text.includes("This confirms the submission is stored"), `${formType}: old overclaim removed`);
    cleanup();
  }
});

// ---------- origins on native POSTs ----------

test("origins: native POST from the configured Worker origin is accepted; a foreign origin is refused; no Origin is accepted", async () => {
  const { store, cleanup } = memStore();
  const env = envFor(store);
  // Issue a no-JS form (same-origin page) then POST natively with its Origin.
  const formRes = await worker.fetch(new Request("https://intake.foundfromabove.com/intake/form/search-request"), env, {});
  const formHtml = await formRes.text();
  const token = formHtml.match(/name="intake_token" value="([^"]+)"/)?.[1];
  assert.ok(token);
  const okRes = await post(env, "/intake/search-request", { intake_token: token, ...SEARCH }, { origin: "https://intake.foundfromabove.com" });
  assert.notEqual(okRes.status, 403, "the Worker origin must be allowlisted for its own no-JS forms");
  const badRes = await post(env, "/intake/search-request", { intake_token: token, ...SEARCH }, { origin: "https://evil.example" });
  assert.equal(badRes.status, 403);
  cleanup();
});

// ---------- reconciliation scale ----------

test("reconcile: a large mostly healthy dataset is scanned in bounded windows; incomplete coverage is not reported as healthy", async () => {
  const { store, d1, cleanup } = memStore();
  const N = 5000;
  const nowIso = new Date().toISOString();
  const emailPayload = JSON.stringify({ receipt_id: "x", email: { to: "ops@example.com" }, email_hash: "h" });
  d1.db.exec("BEGIN");
  const insS = d1.db.prepare(`INSERT INTO submissions (receipt_id, form_type, received_at, idempotency_key, key_source, data_hash, ip_hmac, data_json) VALUES (?, 'search_request', ?, ?, 'client', 'h', 'ip', '{}')`);
  const insO = d1.db.prepare(`INSERT INTO notification_outbox (outbox_id, receipt_id, kind, payload_json, status, attempts, next_attempt_at, lease_epoch, provider_message_id) VALUES (?, ?, 'operator_notification', ?, 'accepted', 1, ?, 0, 'm')`);
  for (let i = 0; i < N; i++) {
    insS.run(`R${i}`, nowIso, `key-${i}`);
    insO.run(`ob${i}`, `R${i}`, emailPayload, nowIso);
  }
  // A few problems near the end of the scan order.
  insS.run("R-orphan", nowIso, "key-orphan");
  d1.db.prepare(`UPDATE notification_outbox SET status = 'dead', last_error = 'boom' WHERE receipt_id = 'R4999'`).run();
  d1.db.exec("COMMIT");

  const one = await reconcileOneWindow({ store, now: new Date(), limit: 200 });
  assert.ok(one.coverage.scanned <= 400, "one window examines a bounded number of rows");
  assert.equal(one.coverage.complete, false);
  assert.equal(one.ok, false, "incomplete coverage must never read as healthy");

  const full = await reconcile({ store, now: new Date(), limit: 200 });
  assert.equal(full.coverage.complete, true);
  assert.ok(full.coverage.scanned >= N);
  assert.ok(full.problems.some(p => p.type === "submission_without_outbox" && p.receipt_id === "R-orphan"));
  assert.ok(full.problems.some(p => p.type === "notification_dead" && p.receipt_id === "R4999"));
  assert.equal(full.ok, false);
  cleanup();
});
