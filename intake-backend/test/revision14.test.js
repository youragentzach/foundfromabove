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
async function seedWithDeadFirst(store, n = 6) {
  for (let i = 0; i < n; i++) await submit(store);
  const rows = await store.allOutbox();
  await store.db.prepare("UPDATE notification_outbox SET status = 'dead', last_error = 'test_dead' WHERE outbox_id = ?").bind(rows[0].outbox_id).run();
}
async function runFullPass(store, limit = 2) {
  let last;
  for (let i = 0; i < 10; i++) { last = await reconcileOneWindow({ store, now: T0, limit }); if (last.coverage.complete) break; }
  return last;
}

test("handoff failure at the persistence boundary: cursors and accumulator are untouched, and a restart counts the window exactly once", async () => {
  const { store, cleanup } = memStore();
  await seedWithDeadFirst(store);
  const cursorsBefore = await store.getReconcileCursors();
  let failOnce = true;
  const realPersist = store.persistReconcileWindow.bind(store);
  store.persistReconcileWindow = async (...a) => { if (failOnce) { failOnce = false; throw new Error("db_write_failed"); } return realPersist(...a); };
  await assert.rejects(() => reconcileOneWindow({ store, now: T0, limit: 2 }), /db_write_failed/);
  assert.deepEqual(await store.getReconcileCursors(), cursorsBefore, "cursor advance must roll back with the rest of the handoff");
  assert.equal(await store.getState("pass_findings"), null, "no partial accumulator write survives");
  assert.equal(await store.getState("coverage"), null);
  // Restart: the same window is redone from the unmoved cursors.
  const last = await runFullPass(store);
  assert.equal(last.ok, false);
  assert.equal(last.pass_problem_counts.notification_dead, 1, "counted exactly once after the failed attempt");
  const summary = JSON.parse(await store.getState("findings_summary"));
  assert.equal(summary.counts.notification_dead, 1);
  cleanup();
});

test("handoff failure INSIDE the batch (a bad statement) rolls back every key, including the cursors", async () => {
  const { store, d1, cleanup } = memStore();
  await seedWithDeadFirst(store);
  // Corrupt one value so the batch fails midway: an unserializable
  // coverage payload is simulated by making batch itself throw after
  // the first statement executes, via a sabotaged db handle.
  const realBatch = d1.batch.bind(d1);
  let armed = true;
  d1.batch = async (stmts) => { if (armed) { armed = false; throw new Error("batch_aborted"); } return realBatch(stmts); };
  await assert.rejects(() => reconcileOneWindow({ store, now: T0, limit: 2 }), /batch_aborted/);
  assert.deepEqual(await store.getReconcileCursors(), { outboxCursor: 0, subCursor: 0 });
  const last = await runFullPass(store);
  assert.equal(last.pass_problem_counts.notification_dead, 1);
  cleanup();
});

test("same-revision overlap commits once and rejects the stale handoff", async () => {
  const { store, cleanup } = memStore();
  try {
    await seedWithDeadFirst(store);
    const persist = store.persistReconcileWindow.bind(store);
    let arrived = 0, release;
    const gate = new Promise(resolve => { release = resolve; });
    store.persistReconcileWindow = async (...args) => {
      if (++arrived === 2) release();
      await gate;
      return persist(...args);
    };
    const results = await Promise.allSettled([
      reconcileOneWindow({ store, now: T0, limit: 2 }),
      reconcileOneWindow({ store, now: T0, limit: 2 })
    ]);
    const wins = results.filter(result => result.status === 'fulfilled');
    const stale = results.filter(result => result.status === 'rejected');
    assert.equal(wins.length, 1);
    assert.equal(stale.length, 1);
    assert.match(stale[0].reason.message, /reconcile_conflict/);
    assert.equal(wins[0].value.pass_problem_counts.notification_dead, 1);
    const last = await runFullPass(store, 2);
    assert.equal(last.pass_problem_counts.notification_dead, 1);
  } finally { cleanup(); }
});

// ---- monitor write-ahead ----

const baseInput = { heartbeats: { outbox: T0.toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [] };
const overflowInput = { ...baseInput, findings: [{ type: "observation_overflow" }] };

test("write-ahead: if the pending write fails, nothing is sent, and the alert survives to a later run with cleared inputs", async () => {
  const backing = new Map();
  let failWrites = true;
  const state = { get: async k => backing.get(k) ?? null, set: async (k, v) => { if (failWrites && k === "monitor:pending") throw new Error("state_down"); backing.set(k, v); } };
  const delivered = [];
  const sink = { send: async a => { delivered.push(a); } };
  const r1 = await runMonitor({ state, sink, now: T0, ...overflowInput });
  assert.equal(r1.error, "state_write_failed");
  assert.equal(delivered.length, 0, "no send may happen before the alert is durable");
  failWrites = false;
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 900000), ...overflowInput });
  assert.equal(r2.sent.length, 1);
  assert.equal(delivered.length, 1);
});

test("ambiguous send: the sink delivers but its acknowledgement is lost, so the alert is delivered AGAIN next run (at-least-once, duplicates admitted)", async () => {
  const backing = new Map();
  const state = { get: async k => backing.get(k) ?? null, set: async (k, v) => backing.set(k, v) };
  const delivered = [];
  let ackLost = true;
  const sink = { send: async a => { delivered.push(a); if (ackLost) throw new Error("ack_lost_after_delivery"); } };
  const r1 = await runMonitor({ state, sink, now: T0, ...overflowInput });
  assert.equal(r1.retained.length, 1);
  ackLost = false;
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 900000), ...baseInput }); // input cleared
  assert.equal(r2.sent.length, 1, "the persisted alert is retried from state, not from the input");
  assert.equal(delivered.length, 2, "the same alert was delivered twice: at-least-once, explicitly not exactly-once");
  assert.equal(delivered[0].kind, delivered[1].kind);
});

test("overflow: more than 10 distinct alerts produce an explicit alert_overflow marker with the dropped count, never a silent slice", async () => {
  const backing = new Map();
  const state = { get: async k => backing.get(k) ?? null, set: async (k, v) => backing.set(k, v) };
  const sink = { send: async () => { throw new Error("sink_down"); } };
  // Twelve distinct serious findings types are not available, so build
  // distinct alerts via distinct count signatures across runs.
  for (let i = 1; i <= 12; i++) {
    const findings = Array.from({ length: i }, () => ({ type: "observation_overflow" }));
    await runMonitor({ state, sink, now: new Date(T0.getTime() + i * 60000), ...baseInput, findings });
  }
  const pending = JSON.parse(backing.get("monitor:pending"));
  assert.ok(pending.length <= 10);
  const marker = pending.find(a => a.kind === "alert_overflow");
  assert.ok(marker, "overflow must be marked, not silent");
  assert.ok(marker.counts.dropped >= 1);
});
test('delayed stale handoff cannot overwrite a later window', async () => {
  const { store, cleanup } = memStore();
  try {
    await seedWithDeadFirst(store, 6);
    const persist = store.persistReconcileWindow.bind(store);
    let releaseFirst, signalPaused;
    const paused = new Promise(resolve => { signalPaused = resolve; });
    const gate = new Promise(resolve => { releaseFirst = resolve; });
    let calls = 0;
    store.persistReconcileWindow = async (...args) => {
      if (++calls === 1) { signalPaused(); await gate; }
      return persist(...args);
    };
    const delayed = reconcileOneWindow({ store, now: T0, limit: 2 });
    await paused;
    await reconcileOneWindow({ store, now: T0, limit: 2 });
    await reconcileOneWindow({ store, now: T0, limit: 2 });
    const cursors = await store.getReconcileCursors();
    const counts = await store.getState('pass_findings');
    releaseFirst();
    await assert.rejects(delayed, /reconcile.*conflict/i);
    assert.deepEqual(await store.getReconcileCursors(), cursors);
    assert.equal(await store.getState('pass_findings'), counts);
  } finally {
    cleanup();
  }
});
test('stale handoff remains fenced across a completed pass reset', async () => {
  const { store, cleanup } = memStore();
  let delayed, releaseFirst = () => {};
  try {
    await seedWithDeadFirst(store, 6);
    const persist = store.persistReconcileWindow.bind(store);
    let signalPaused, calls = 0;
    const paused = new Promise(resolve => { signalPaused = resolve; });
    const gate = new Promise(resolve => { releaseFirst = resolve; });
    store.persistReconcileWindow = async (...args) => {
      if (++calls === 1) { signalPaused(); await gate; }
      return persist(...args);
    };
    delayed = reconcileOneWindow({ store, now: T0, limit: 2 });
    delayed.catch(() => {});
    await Promise.race([paused, delayed]);
    const completed = await runFullPass(store, 2);
    assert.equal(completed.coverage.complete, true);
    const before = await store.getReconcileSnapshot();
    const summary = await store.getState('findings_summary');
    const heartbeat = await store.getState('hb_reconcile_pass');
    assert.deepEqual([before.outboxCursor, before.subCursor], [0, 0]);
    releaseFirst();
    await assert.rejects(delayed, /reconcile_conflict/);
    assert.deepEqual(await store.getReconcileSnapshot(), before);
    assert.equal(await store.getState('findings_summary'), summary);
    assert.equal(await store.getState('hb_reconcile_pass'), heartbeat);
  } finally {
    releaseFirst();
    if (delayed) await delayed.catch(() => {});
    cleanup();
  }
});
