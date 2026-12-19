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
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
async function submit(store) {
  const r = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });
  return r.body.receipt_id;
}
const obs = (store, row, over = {}) => store.recordObservation({
  outboxId: row.outbox_id, receiptId: row.receipt_id, providerMessageId: null,
  workerId: "W", epoch: 1, atIso: new Date().toISOString(), ...over,
});

test("NULL duplicates: the same send recorded twice (continuation and branch) with an unknown ID collapses to one observation", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const row = (await store.allOutbox())[0];
  const key = `${row.outbox_id}:send-1`;
  await obs(store, row, { obsKey: key });
  await obs(store, row, { obsKey: key }); // the second callback for the same send
  const all = await store.getObservations(row.outbox_id);
  assert.equal(all.length, 1, "per-send identity deduplicates even when the provider ID is NULL");
  cleanup();
});

test("distinct unknown accepts are NOT collapsed: two sends, two NULL-ID observations, both preserved", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  const row = (await store.allOutbox())[0];
  await obs(store, row, { obsKey: `${row.outbox_id}:send-1` });
  await obs(store, row, { obsKey: `${row.outbox_id}:send-2` });
  const all = await store.getObservations(row.outbox_id);
  assert.equal(all.length, 2);
  const c = await store.correlateObservation(row.outbox_id);
  assert.deepEqual({ action: c.action, providerMessageId: c.providerMessageId }, { action: "mark", providerMessageId: null },
    "acceptance is real, ID unknown: mark with NULL and let reconciliation flag the missing ID");
  cleanup();
});

test("late-ID ordering: an early NULL-ID observation followed by an ID-bearing one correlates to the ID, not to observations[0]", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  await obs(store, row, { obsKey: `${row.outbox_id}:send-1`, atIso: "2026-12-19T00:00:00.000Z" });
  await obs(store, row, { obsKey: `${row.outbox_id}:send-2`, providerMessageId: "msg_known", atIso: "2026-12-19T00:05:00.000Z" });
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "dup" }; } };
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted_from_observation");
  assert.equal(out.results[0].provider_message_id, "msg_known");
  assert.equal(calls, 0);
  const finalRow = (await store.allOutbox())[0];
  assert.equal(finalRow.provider_message_id, "msg_known");
  const report = await reconcile({ store, now: new Date() });
  assert.ok(!report.problems.some(p => p.type === "accepted_without_provider_id" && p.receipt_id === receipt), "the row itself has a known ID, so it is not an accepted-without-ID row");
  assert.ok(report.problems.some(p => p.type === "unresolved_null_observation" && p.receipt_id === receipt), "but the distinct NULL-ID send stays flagged for operator correlation: a shared provider key does not prove it was the same acceptance");
  cleanup();
});

test("conflicting IDs escalate: no mark, no send, terminal state, reconciliation surfaces the competition", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  await obs(store, row, { obsKey: `${row.outbox_id}:send-1`, providerMessageId: "id_one" });
  await obs(store, row, { obsKey: `${row.outbox_id}:send-2`, providerMessageId: "id_two" });
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "id_three" }; } };
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "competing_observations_escalated");
  assert.equal(calls, 0, "conflicting evidence must never trigger another send");
  const finalRow = (await store.allOutbox())[0];
  assert.equal(finalRow.status, "dead");
  assert.equal(finalRow.last_error, "competing_provider_observations");
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "competing_provider_observations" && p.receipt_id === receipt));
  cleanup();
});

test("two synthetic sends through the processor (fake notifier, not a real provider): the retry sends before the first send's late NULL observation lands; both are preserved and the row carries the known ID", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  let calls = 0;
  const notifier = {
    notify: async () => {
      calls += 1;
      if (calls === 1) { await sleep(300); return { accepted: true, providerMessageId: null }; } // late, ID unknown
      return { accepted: true, providerMessageId: "msg_second" };
    },
  };
  const out1 = await processOutbox({ store, notifier, workerId: "W1", sendTimeoutMs: 50 });
  assert.notEqual(out1.results[0].outcome, "accepted");
  // The retry runs BEFORE the first send's late success lands (300ms), so
  // at retry time there is genuinely no observation: it must send.
  const out2 = await processOutbox({ store, notifier, workerId: "W2", sendTimeoutMs: 5000, nowFn: () => new Date(Date.now() + 2 * 60 * 1000) });
  assert.equal(calls, 2, "the retry really sent (no observation existed yet)");
  assert.equal(out2.results[0].outcome, "accepted");
  await sleep(400); // now the first send's late success lands and is recorded under its own key
  const observations = await store.getObservations((await store.allOutbox())[0].outbox_id);
  assert.equal(observations.length, 2, "both sends' evidence is preserved under distinct keys");
  const row = (await store.allOutbox())[0];
  assert.equal(row.provider_message_id, "msg_second");
  cleanup();
});

test("reclaim plus duplicate callbacks: one send, recorded by both the continuation and the branch after a fenced-out mark, stays one observation", async () => {
  const { store, cleanup } = memStore();
  await submit(store);
  let calls = 0;
  const notifier = {
    notify: async () => {
      calls += 1;
      const future = new Date(Date.now() + 10 * 60 * 1000);
      await store.claimOutbox({ workerId: "B", nowIso: future.toISOString(), leaseExpiresIso: new Date(Date.now() + 250).toISOString(), limit: 5 });
      return { accepted: true, providerMessageId: null }; // accepted, ID unknown
    },
  };
  const outA = await processOutbox({ store, notifier, workerId: "A", leaseMs: 200 });
  assert.equal(outA.results[0].outcome, "accepted_observed_unmarked");
  await sleep(50); // let any continuation callback land too
  const row = (await store.allOutbox())[0];
  const observations = await store.getObservations(row.outbox_id);
  assert.equal(observations.length, 1, "both recorders of the same send share its obs_key");
  await sleep(300);
  const outB = await processOutbox({ store, notifier, workerId: "B" });
  assert.equal(outB.results[0].outcome, "accepted_from_observation");
  assert.equal(calls, 1);
  cleanup();
});
