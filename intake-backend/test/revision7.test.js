import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { processOutbox } from "../src/outbox-worker.js";
import { reconcile } from "../src/reconcile.js";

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
  for (const k of ["claimOutbox", "markAccepted", "markFailed", "establishFirstAttempt", "getOutboxById", "renewLease", "freezePayload", "allSubmissions", "allOutbox", "reconcileScan", "reconcileWindow", "getObservations", "recordObservation"]) {
    if (!overrides[k]) w[k] = (...a) => store[k](...a);
  }
  Object.assign(w, overrides);
  return w;
}
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
async function submit(store) {
  const r = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });
  return r.body.receipt_id;
}

test("late success after reclaim: the observation survives the fenced-out mark, and the reclaimer marks from it without resending", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  let calls = 0;
  const notifier = {
    notify: async () => {
      calls += 1;
      // A is slow; its lease expires and B reclaims before A returns.
      const future = new Date(Date.now() + 10 * 60 * 1000);
      await store.claimOutbox({ workerId: "B", nowIso: future.toISOString(), leaseExpiresIso: new Date(Date.now() + 250).toISOString(), limit: 5 });
      return { accepted: true, providerMessageId: "late_msg_1" };
    },
  };
  const outA = await processOutbox({ store, notifier, workerId: "A", leaseMs: 200 });
  assert.equal(outA.results[0].outcome, "accepted_observed_unmarked");
  await sleep(300); // B's reclaim lease lapses so B's own run can claim the row
  const rowMid = (await store.allOutbox())[0];
  assert.notEqual(rowMid.status, "accepted", "A's stale mark must not overwrite B's claim state");
  const outB = await processOutbox({ store, notifier, workerId: "B", leaseMs: 60000 });
  assert.equal(calls, 1, "no resend: the observation is the evidence");
  assert.equal(outB.results[0].outcome, "accepted_from_observation");
  const row = (await store.allOutbox())[0];
  assert.equal(row.status, "accepted");
  assert.equal(row.provider_message_id, "late_msg_1");
  void receipt;
  cleanup();
});

test("mark/write failure with a working observation store: recovery marks from the observation on the next run", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "msg_x" }; } };
  const broken = wrap(store, { markAccepted: async () => { throw new Error("db_write_failed"); } });
  const out1 = await processOutbox({ store: broken, notifier, workerId: "W" });
  assert.equal(out1.results[0].outcome, "accepted_observed_unmarked");
  const out2 = await processOutbox({ store, notifier, workerId: "W2" });
  assert.equal(out2.results[0].outcome, "accepted_from_observation");
  assert.equal(calls, 1);
  cleanup();
});

test("competing observations: two distinct provider IDs for one row are both kept as evidence and surfaced", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  const now = new Date().toISOString();
  await store.recordObservation({ outboxId: row.outbox_id, receiptId: receipt, providerMessageId: "id_one", workerId: "A", epoch: 1, atIso: now });
  await store.recordObservation({ outboxId: row.outbox_id, receiptId: receipt, providerMessageId: "id_two", workerId: "B", epoch: 2, atIso: now });
  const observations = await store.getObservations(row.outbox_id);
  assert.equal(observations.length, 2);
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "competing_provider_observations" && p.receipt_id === receipt));
  assert.ok(report.problems.some(p => p.type === "accepted_observation_unmarked" && p.receipt_id === receipt));
  cleanup();
});

test("timeout ordering: a provider success that lands after the local timeout is observed late and marked on the next run, one provider call total", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; await sleep(300); return { accepted: true, providerMessageId: "slow_msg" }; } };
  const out1 = await processOutbox({ store, notifier, workerId: "W", sendTimeoutMs: 50 });
  assert.notEqual(out1.results[0].outcome, "accepted", "the timeout path cannot claim the acceptance it has not seen");
  await sleep(400); // the late success lands; the continuation records it while the process lives
  // The timeout failure scheduled a backoff; make the row due for the
  // recovery run (in production the next cron after the backoff does this).
  const out2 = await processOutbox({ store, notifier, workerId: "W2", sendTimeoutMs: 5000, nowFn: () => new Date(Date.now() + 2 * 60 * 1000) });
  assert.equal(calls, 1, "the late observation prevents a duplicate send");
  assert.equal(out2.results[0].outcome, "accepted_from_observation");
  const row = (await store.allOutbox())[0];
  assert.equal(row.provider_message_id, "slow_msg");
  cleanup();
});

test("persistence failure: when both the observation and the mark fail, the outcome is explicitly unknown", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const notifier = { notify: async () => ({ accepted: true, providerMessageId: "msg_lost" }) };
  const broken = wrap(store, {
    markAccepted: async () => { throw new Error("db_down"); },
    recordObservation: async () => { throw new Error("db_down"); },
  });
  const out = await processOutbox({ store: broken, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted_unrecorded_unknown");
  cleanup();
});

test("observation read failure fails closed: an existing acceptance is not resent past a broken evidence read, and recovery marks from it", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  // Prior acceptance evidence exists (an earlier worker saw the provider accept).
  await store.recordObservation({ outboxId: row.outbox_id, receiptId: receipt, providerMessageId: "prior_msg", workerId: "earlier", epoch: 1, atIso: new Date().toISOString() });
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "dup_msg" }; } };
  const brokenRead = wrap(store, { getObservations: async () => { throw new Error("observation_store_down"); } });
  const out1 = await processOutbox({ store: brokenRead, notifier, workerId: "W" });
  assert.equal(out1.results[0].outcome, "observation_read_failed_deferred");
  assert.equal(calls, 0, "no send may proceed when the evidence read failed");
  const deferred = (await store.allOutbox())[0];
  assert.equal(deferred.status, "pending");
  assert.equal(deferred.last_error, "observation_read_failed");
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "observation_read_failed" && p.receipt_id === receipt));
  // Recovery: with the read working again, the row is marked from the
  // existing observation. The provider is never called at all.
  const out2 = await processOutbox({ store, notifier, workerId: "W2", nowFn: () => new Date(Date.now() + 6 * 60 * 1000) });
  assert.equal(out2.results[0].outcome, "accepted_from_observation");
  assert.equal(calls, 0);
  const finalRow = (await store.allOutbox())[0];
  assert.equal(finalRow.status, "accepted");
  assert.equal(finalRow.provider_message_id, "prior_msg");
  cleanup();
});
