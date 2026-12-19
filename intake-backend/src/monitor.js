// Independent monitor CONTRACT (design + testable core, NOT a deployed
// monitor). Nothing in this bundle alerts anyone today.
//
// Intended architecture, when and if it is ever configured:
// - A SEPARATE Worker with its OWN cron trigger (for example every 15
//   minutes) runs this evaluation. It does not share the intake
//   worker's scheduler, so a stopped intake cron cannot also silence
//   the monitor, and a stopped monitor cron is itself detectable only
//   by an external check (a monitor cannot watch its own scheduler;
//   that residual gap needs a platform-level or third-party ping and
//   is stated, not solved, here).
// - The intake worker writes only heartbeats and scan summaries into
//   the shared state table (keys: hb_outbox, hb_reconcile_pass,
//   coverage). The monitor READS those plus reconciliation findings.
//   It never writes intake state and never sends notifications.
// - Alerts go to a sink with its own credentials, distinct from the
//   notification provider path. A sink failure must not lose the
//   alert: undelivered alerts stay pending in monitor state and are
//   retried on the next run.
// - Alert payloads are bounded and PII-free by construction: condition
//   types, counts, and ages only. No receipt IDs, no email addresses,
//   no submission content.
//
// Independence and delivery are NOT claimed: they exist only when this
// is deployed as its own Worker with its own trigger and sink, and
// tested end to end on the real platform. Until then this module is a
// contract with local tests against a fake clock and a synthetic sink.

export const SERIOUS_FINDINGS = new Set([
  "competing_provider_observations",
  "observation_overflow",
  "unresolved_null_observation",
  "accepted_observation_unmarked",
  "accepted_without_provider_id",
  "observation_read_failed",
  "submission_without_outbox",
  "stuck_claimed",
  "notification_dead",
  "notification_stuck",
]);

export function evaluateMonitor({ now, heartbeats = {}, coverage = null, findings = [], config = {} }) {
  const outboxMaxAgeMs = config.outboxMaxAgeMs ?? 30 * 60_000;
  const reconcileMaxAgeMs = config.reconcileMaxAgeMs ?? 3 * 60 * 60_000;
  const alerts = [];
  const age = (iso) => (iso ? now.getTime() - new Date(iso).getTime() : Infinity);
  if (age(heartbeats.outbox) > outboxMaxAgeMs) {
    alerts.push({ kind: "heartbeat_missed", component: "outbox", age_minutes: Math.floor(age(heartbeats.outbox) / 60000) || null });
  }
  if (age(heartbeats.reconcilePass) > reconcileMaxAgeMs) {
    alerts.push({ kind: "heartbeat_missed", component: "reconcile", age_minutes: Math.floor(age(heartbeats.reconcilePass) / 60000) || null });
  }
  if (coverage && coverage.complete === false && age(coverage.at) > reconcileMaxAgeMs) {
    alerts.push({ kind: "coverage_stale", component: "reconcile", windows_scanned: coverage.windowsScanned ?? null });
  }
  const serious = findings.filter(f => SERIOUS_FINDINGS.has(f.type));
  if (serious.length > 0) {
    const counts = {};
    for (const f of serious) counts[f.type] = (counts[f.type] ?? 0) + 1;
    alerts.push({ kind: "serious_findings", component: "reconcile", counts });
  }
  return alerts;
}

// Signatures include finding COUNTS, not just types: an unchanged type
// set with growing counts is a changed condition and must re-alert.
// Age is informational only and deliberately NOT part of the
// signature: a missed heartbeat grows older every run, and keying
// dedupe on age would re-alert (and duplicate the pending set) on
// every tick.
const alertSig = (a) => `${a.kind}:${a.component}:${a.counts ? JSON.stringify(a.counts, Object.keys(a.counts).sort()) : ""}`;
const signature = (alerts) => alerts.map(alertSig).sort().join("|");

// Stateful runner over a tiny key/value state interface ({ get, set }),
// so tests drive it in memory and a future deployment binds it to its
// own state store. Handles cooldown dedupe, sink failure retention, and
// a single recovery notice when conditions clear.
export async function runMonitor({ state, sink, now, cooldownMs = 6 * 60 * 60_000, ...evaluation }) {
  // Durable pending set: alerts that failed delivery are PERSISTED, not
  // just returned. A later run retries them even if the finding that
  // produced them no longer appears in that run's input, so a sink
  // outage followed by a clean window cannot silently lose an alert.
  // Bounded: at most 10 distinct alerts are retained, oldest dropped.
  let pending = [];
  try { pending = JSON.parse((await state.get("monitor:pending")) ?? "[]"); } catch { pending = []; }
  const current = evaluateMonitor({ now, ...evaluation });
  const seen = new Set(pending.map(alertSig));
  for (const a of current) if (!seen.has(alertSig(a))) { pending.push(a); seen.add(alertSig(a)); }
  // Bounded overflow is EXPLICIT, never a silent slice: if the merged
  // set exceeds the cap, the oldest entries are replaced by a single
  // overflow marker carrying the dropped count, so the loss itself is
  // alerted rather than hidden.
  if (pending.length > 10) {
    const dropped = pending.length - 9;
    pending = [...pending.slice(-9), { kind: "alert_overflow", component: "monitor", counts: { dropped } }];
  }
  // WRITE-AHEAD: the merged pending set is persisted BEFORE any send is
  // attempted. If this write fails, nothing is sent: an alert that
  // exists only in memory could be lost by a crash before the next
  // state write, especially if the producing finding then clears.
  // Delivery is therefore at-least-once, never exactly-once: if the
  // post-send state write fails, already-delivered alerts remain in
  // the persisted set and will be delivered again on the next run.
  if (pending.length > 0) {
    try { await state.set("monitor:pending", JSON.stringify(pending)); }
    catch { return { sent: [], retained: pending, error: "state_write_failed" }; }
  }

  const last = JSON.parse((await state.get("monitor:last")) ?? "null");
  const currentSig = signature(current);
  if (pending.length === 0 && current.length === 0) {
    if (last && last.sig) {
      const recovery = { kind: "recovered", component: "monitor", previous: last.sig };
      try { await sink.send(recovery); await state.set("monitor:last", JSON.stringify({ sig: "", at: now.toISOString() })); return { sent: [recovery], retained: [] }; }
      catch { await state.set("monitor:pending", JSON.stringify([recovery])); return { sent: [], retained: [recovery] }; }
    }
    return { sent: [], retained: [] };
  }
  if (pending.length === current.length && current.length > 0 && last && last.sig === currentSig
      && now.getTime() - new Date(last.at).getTime() < cooldownMs) {
    return { sent: [], retained: [], suppressed: currentSig };
  }
  const sent = [], retained = [];
  for (const alert of pending) {
    try { await sink.send(alert); sent.push(alert); } catch { retained.push(alert); }
  }
  await state.set("monitor:pending", JSON.stringify(retained));
  if (retained.length === 0 && current.length > 0) {
    await state.set("monitor:last", JSON.stringify({ sig: currentSig, at: now.toISOString() }));
  } else if (retained.length === 0 && sent.length > 0 && current.length === 0) {
    // Pending alerts drained into a now-clean input: record that an
    // alerted condition existed and was delivered, so the next clean
    // run can announce recovery exactly once.
    await state.set("monitor:last", JSON.stringify({ sig: signature(sent), at: now.toISOString() }));
  }
  return { sent, retained };
}
