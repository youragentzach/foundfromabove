import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { reconcileOneWindow } from "../src/reconcile.js";
import { runMonitor } from "../src/monitor.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const CFG = { from: "FFA <hello@foundfromabove.com>", to: "ops@example.com", operatorBaseUrl: "https://intake.example.invalid" };
const SEARCH = { name: "TEST", phone: "202-555-0147", email: "t@example.com", what_was_lost: "Pet", city: "C", state: "S" };
const T0 = new Date("2026-12-19T12:00:00.000Z");

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
async function submit(store) {
  const r = await handleSubmission({ store, formType: "search_request", fields: { ...SEARCH, submission_id: randomUUID() }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch", notifyConfig: CFG });
  return r.body.receipt_id;
}

test("pass-level handoff: a bad early window followed by a clean final window still produces a non-ok pass, a persisted findings summary, and a heartbeat", async () => {
  const { store, cleanup } = memStore();
  // 6 submissions; the FIRST outbox row is dead, the rest healthy.
  for (let i = 0; i < 6; i++) await submit(store);
  const rows = await store.allOutbox();
  await store.db.prepare("UPDATE notification_outbox SET status = 'dead', last_error = 'test_dead' WHERE outbox_id = ?").bind(rows[0].outbox_id).run();
  // Window size 2: the dead row is in window 1; the final window is clean.
  let last;
  for (let i = 0; i < 6; i++) {
    last = await reconcileOneWindow({ store, now: T0, limit: 2 });
    if (last.coverage.complete) break;
  }
  assert.equal(last.coverage.complete, true);
  assert.equal(last.ok, false, "a clean final window must not launder a bad earlier window into a healthy pass");
  assert.ok((last.pass_problem_counts.notification_dead ?? 0) >= 1);
  const summary = JSON.parse(await store.getState("findings_summary"));
  assert.ok(summary.counts.notification_dead >= 1, "the pass summary is persisted for the monitor");
  assert.equal(await store.getState("hb_reconcile_pass"), T0.toISOString(), "pass completion heartbeat persisted");
  const coverage = JSON.parse(await store.getState("coverage"));
  assert.equal(coverage.complete, true);
  cleanup();
});

test("sink failure followed by cleared inputs and a restart: the persisted pending alert is still delivered, then recovery follows", async () => {
  const backing = new Map();
  const state = { get: async k => backing.get(k) ?? null, set: async (k, v) => backing.set(k, v) };
  let fail = true;
  const delivered = [];
  const sink = { send: async a => { if (fail) throw new Error("sink_down"); delivered.push(a); } };
  const badInput = { heartbeats: { outbox: T0.toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [{ type: "observation_overflow" }] };
  const r1 = await runMonitor({ state, sink, now: T0, ...badInput });
  assert.equal(r1.retained.length, 1);
  assert.ok(JSON.parse(backing.get("monitor:pending")).length === 1, "the failed alert is persisted, not just returned");
  // Inputs clear completely, the sink recovers, and the monitor process
  // "restarts" (fresh call; only the state store survives).
  fail = false;
  const cleanInput = { heartbeats: { outbox: T0.toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [] };
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 15 * 60000), ...cleanInput });
  assert.equal(r2.sent.length, 1, "the earlier overflow alert is delivered even though the finding vanished from the input");
  assert.equal(r2.sent[0].kind, "serious_findings");
  const r3 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 30 * 60000), ...cleanInput });
  assert.equal(r3.sent.length, 1);
  assert.equal(r3.sent[0].kind, "recovered", "recovery is announced only after the pending alert actually delivered");
});

test("counts are part of the signature: same finding types with higher counts re-alert inside the cooldown", async () => {
  const backing = new Map();
  const state = { get: async k => backing.get(k) ?? null, set: async (k, v) => backing.set(k, v) };
  const delivered = [];
  const sink = { send: async a => { delivered.push(a); } };
  const base = { heartbeats: { outbox: T0.toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() } };
  const r1 = await runMonitor({ state, sink, now: T0, ...base, findings: [{ type: "observation_overflow" }] });
  assert.equal(r1.sent.length, 1);
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 15 * 60000), ...base, findings: [{ type: "observation_overflow" }, { type: "observation_overflow" }, { type: "observation_overflow" }] });
  assert.equal(r2.sent.length, 1, "counts grew from 1 to 3: a changed signature, not a duplicate");
  assert.equal(r2.sent[0].counts.observation_overflow, 3);
});
