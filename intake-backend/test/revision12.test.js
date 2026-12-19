import { test } from "node:test";
import assert from "node:assert/strict";

import { evaluateMonitor, runMonitor, SERIOUS_FINDINGS } from "../src/monitor.js";

// Monitor contract tests: fake clock, in-memory state, synthetic sink.
// These prove the contract's logic only. No real scheduler, sink, or
// delivery exists; independence is a deployment property, untested here.

const T0 = new Date("2026-12-19T12:00:00.000Z");
const memState = () => { const m = new Map(); return { get: async k => m.get(k) ?? null, set: async (k, v) => m.set(k, v) }; };
const okSink = () => { const sent = []; return { sent, send: async a => { sent.push(a); } }; };
const freshHeartbeats = { outbox: T0.toISOString(), reconcilePass: T0.toISOString() };

test("missed heartbeats: a silent outbox processor and a stale reconcile pass each alert, with ages and no content", () => {
  const alerts = evaluateMonitor({ now: T0, heartbeats: { outbox: new Date(T0 - 45 * 60000).toISOString(), reconcilePass: new Date(T0 - 4 * 3600000).toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [] });
  assert.deepEqual(alerts.map(a => `${a.kind}:${a.component}`).sort(), ["heartbeat_missed:outbox", "heartbeat_missed:reconcile"]);
  assert.equal(alerts.find(a => a.component === "outbox").age_minutes, 45);
  const blob = JSON.stringify(alerts);
  assert.ok(!blob.includes("@") && !blob.includes("FFA-"), "alerts carry no emails or receipt IDs");
});

test("stale or incomplete coverage alerts only when it is also old: a fresh incomplete pass is progress, not an alarm", () => {
  const fresh = evaluateMonitor({ now: T0, heartbeats: freshHeartbeats, coverage: { complete: false, windowsScanned: 200, at: T0.toISOString() }, findings: [] });
  assert.equal(fresh.length, 0);
  const stale = evaluateMonitor({ now: T0, heartbeats: freshHeartbeats, coverage: { complete: false, windowsScanned: 200, at: new Date(T0 - 4 * 3600000).toISOString() }, findings: [] });
  assert.ok(stale.some(a => a.kind === "coverage_stale"));
});

test("serious findings alert as bounded type counts, including overflow; routine tallies do not alert", () => {
  const findings = [
    { type: "observation_overflow", receipt_id: "FFA-SECRET1" },
    { type: "observation_overflow", receipt_id: "FFA-SECRET2" },
    { type: "unresolved_null_observation", receipt_id: "FFA-SECRET3" },
    { type: "accepted", receipt_id: "FFA-SECRET4" },
  ];
  const alerts = evaluateMonitor({ now: T0, heartbeats: freshHeartbeats, coverage: { complete: true, at: T0.toISOString() }, findings });
  const a = alerts.find(x => x.kind === "serious_findings");
  assert.ok(a);
  assert.deepEqual(a.counts, { observation_overflow: 2, unresolved_null_observation: 1 });
  assert.ok(!JSON.stringify(a).includes("FFA-SECRET"), "receipt IDs are stripped; counts only");
  assert.ok(SERIOUS_FINDINGS.has("observation_overflow"));
});

test("sink failure retains the alert and the next run retries it; recovery after success emits one recovery notice", async () => {
  const state = memState();
  let fail = true;
  const delivered = [];
  const sink = { send: async a => { if (fail) throw new Error("sink_down"); delivered.push(a); } };
  const bad = { heartbeats: { outbox: new Date(T0 - 3600000).toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [] };
  const r1 = await runMonitor({ state, sink, now: T0, ...bad });
  assert.equal(r1.sent.length, 0);
  assert.equal(r1.retained.length, 1, "a failed sink must not lose the alert");
  fail = false;
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 15 * 60000), ...bad });
  assert.equal(r2.sent.length, 1, "the retained alert is retried, not suppressed by a cooldown that never delivered");
  const at = (d) => ({ heartbeats: { outbox: d.toISOString(), reconcilePass: d.toISOString() }, coverage: { complete: true, at: d.toISOString() }, findings: [] });
  const r3 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 30 * 60000), ...at(new Date(T0.getTime() + 30 * 60000)) });
  assert.equal(r3.sent.length, 1);
  assert.equal(r3.sent[0].kind, "recovered");
  const r4 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 45 * 60000), ...at(new Date(T0.getTime() + 45 * 60000)) });
  assert.equal(r4.sent.length, 0, "recovery is announced once");
});

test("cooldown dedupes an unchanged alert set, and a changed set (escalation) breaks through", async () => {
  const state = memState();
  const sink = okSink();
  const bad = { heartbeats: { outbox: new Date(T0 - 3600000).toISOString(), reconcilePass: T0.toISOString() }, coverage: { complete: true, at: T0.toISOString() }, findings: [] };
  const r1 = await runMonitor({ state, sink, now: T0, ...bad });
  assert.equal(r1.sent.length, 1);
  const r2 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 15 * 60000), ...bad });
  assert.equal(r2.sent.length, 0);
  assert.ok(r2.suppressed);
  const worse = { ...bad, findings: [{ type: "observation_overflow" }] };
  const r3 = await runMonitor({ state, sink, now: new Date(T0.getTime() + 30 * 60000), ...worse });
  assert.equal(r3.sent.length, 2, "new serious findings are a new signature and alert immediately");
});
