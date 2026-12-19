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
async function submit(store) {
  const r = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });
  return r.body.receipt_id;
}
const obs = (store, row, over = {}) => store.recordObservation({
  outboxId: row.outbox_id, receiptId: row.receipt_id, providerMessageId: null,
  workerId: "W", epoch: 1, atIso: new Date().toISOString(), ...over,
});

test("ordering 1: NULL observation first, known ID second: row correlates to the ID and the NULL stays flagged, not hidden", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  await obs(store, row, { obsKey: `${row.outbox_id}:s1`, atIso: "2026-12-19T00:00:00.000Z" });
  await obs(store, row, { obsKey: `${row.outbox_id}:s2`, providerMessageId: "msg_late_id", atIso: "2026-12-19T00:05:00.000Z" });
  const out = await processOutbox({ store, notifier: { notify: async () => { throw new Error("must not send"); } }, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted_from_observation");
  const report = await reconcile({ store, now: new Date() });
  const flag = report.problems.find(p => p.type === "unresolved_null_observation" && p.receipt_id === receipt);
  assert.ok(flag, "the distinct NULL send must remain visible to operators");
  assert.equal(flag.provider_message_ids[0], "msg_late_id");
  cleanup();
});

test("ordering 2: row already marked accepted with an ID, then a late NULL observation from another send arrives: flagged, row untouched, no resend", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  let calls = 0;
  const notifier = { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "msg_main" }; } };
  const out = await processOutbox({ store, notifier, workerId: "W" });
  assert.equal(out.results[0].outcome, "accepted");
  const row = (await store.allOutbox())[0];
  assert.equal(row.provider_message_id, "msg_main");
  await obs(store, row, { obsKey: `${row.outbox_id}:other-send`, atIso: new Date(Date.now() + 60000).toISOString() });
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "unresolved_null_observation" && p.receipt_id === receipt));
  const after = (await store.allOutbox())[0];
  assert.equal(after.status, "accepted");
  assert.equal(after.provider_message_id, "msg_main", "the late evidence never overwrites the row");
  assert.equal(calls, 1, "flagging never triggers a resend");
  cleanup();
});

test("same-send duplicate callbacks with one obs_key: whichever result lands first is the record, and a second callback can neither duplicate nor upgrade it", async () => {
  const { store, cleanup } = memStore();
  // Ordering A: NULL first, then a known-ID callback for the SAME send.
  const receiptA = await submit(store);
  const rowA = (await store.allOutbox())[0];
  const keyA = `${rowA.outbox_id}:send-A`;
  await obs(store, rowA, { obsKey: keyA });
  await obs(store, rowA, { obsKey: keyA }); // duplicate NULL callback
  await obs(store, rowA, { obsKey: keyA, providerMessageId: "msg_upgrade_attempt" }); // same send, later callback carrying an ID
  const allA = await store.getObservations(rowA.outbox_id);
  assert.equal(allA.length, 1, "one send, one observation row, however many callbacks record it");
  assert.equal(allA[0].provider_message_id, null, "INSERT OR IGNORE keeps the first record: a later callback cannot upgrade a NULL in place");
  // Precision about what is proven here: obs_key uniqueness SUPPRESSES
  // the second write; it does not make two callback results identical.
  // In the processor, both recorders consume the same settled rawNotify
  // promise, so they pass the same accepted value by construction. These
  // direct store calls are an ADAPTER-LEVEL simulation with deliberately
  // differing values, not provider callback integration: whether a real
  // provider's duplicate deliveries always carry identical IDs is
  // UNVERIFIED provider semantics. The conservative consequence stands:
  // correlation marks with a NULL ID and reconciliation flags
  // accepted_without_provider_id, rather than trusting an ID that
  // arrived on a suppressed duplicate write.
  const cA = await store.correlateObservation(rowA.outbox_id);
  assert.deepEqual({ action: cA.action, providerMessageId: cA.providerMessageId }, { action: "mark", providerMessageId: null });

  // Ordering B: known ID first, then a NULL callback for the same send.
  const receiptB = await submit(store);
  const rowB = (await store.allOutbox()).find(r => r.receipt_id === receiptB);
  const keyB = `${rowB.outbox_id}:send-B`;
  await obs(store, rowB, { obsKey: keyB, providerMessageId: "msg_first" });
  await obs(store, rowB, { obsKey: keyB }); // duplicate NULL callback
  const allB = await store.getObservations(rowB.outbox_id);
  assert.equal(allB.length, 1);
  assert.equal(allB[0].provider_message_id, "msg_first", "the first record stands in this ordering too");
  const report = await reconcile({ store, now: new Date() });
  assert.ok(!report.problems.some(p => p.type === "unresolved_null_observation" && p.receipt_id === receiptB),
    "no DISTINCT null send exists for row B, so no unresolved flag");
  cleanup();
});

test("overflow: more observations than the bounded read escalates correlation and is flagged, never silently truncated into a decision", async () => {
  const { store, cleanup } = memStore();
  const receipt = await submit(store);
  const row = (await store.allOutbox())[0];
  // Twelve NULL-ID observations from distinct sends. (Same-ID repeats
  // cannot build an overflow: the (outbox_id, provider_message_id)
  // primary key already dedupes identical IDs, which is correct, since
  // they are the same evidence. NULLs are distinct under that key, so
  // distinct unknown sends are the reachable overflow, and with no known
  // ID present, competing IDs cannot mask the finding.)
  for (let i = 0; i < 12; i++) await obs(store, row, { obsKey: `${row.outbox_id}:s${i}` });
  const c = await store.correlateObservation(row.outbox_id);
  assert.equal(c.action, "escalate");
  assert.equal(c.reason, "observation_overflow", "the exact overflow finding, not a competing-ID escalation");
  let calls = 0;
  const out = await processOutbox({ store, notifier: { notify: async () => { calls += 1; return { accepted: true, providerMessageId: "x" }; } }, workerId: "W" });
  assert.equal(out.results[0].outcome, "competing_observations_escalated");
  assert.equal(calls, 0);
  const report = await reconcile({ store, now: new Date() });
  assert.ok(report.problems.some(p => p.type === "observation_overflow" && p.receipt_id === receipt), "reconciliation reports the overflow exactly");
  assert.ok(!report.problems.some(p => p.type === "competing_provider_observations" && p.receipt_id === receipt), "no known IDs at all, so no competing-ID finding may mask the overflow");
  cleanup();
});
