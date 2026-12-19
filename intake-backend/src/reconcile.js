// Reconciliation (revision 4): a WINDOWED scan with explicit coverage.
//
// Cost model, stated honestly: each window examines at most `limit` rows
// (plus one indexed lookup per scanned row). A full pass therefore costs
// in proportion to table size; nothing about it is flat. The scheduled
// path runs ONE window per run and persists the cursor in reconcile_state,
// so coverage accumulates across runs and full coverage takes
// ceil(rows / limit) runs: that lag is reported, not hidden. The one-off
// path (this module's default) loops windows until the pass completes or
// its window budget runs out, and says which happened.
//
// A report with coverage.complete = false is NOT a healthy result: it
// means part of the data was not examined in this pass. "Healthy" requires
// a complete pass with no problems.
//
// The legacy whole-table scan (store.reconcileScan: exact COUNTs and
// anti-join orphan checks over every row on every run) remains available
// for small one-off checks only; its cost grows with the tables.
//
// What this is NOT: it is not a dead-man monitor and not an alert. No
// verified independent always-on monitoring exists; that remains a
// production BLOCKER (LIMITATIONS.md). This check detects problems only
// when someone or something runs it.

export async function reconcile({ store, now = new Date(), stuckAfterMs = 30 * 60 * 1000, limit = 200, maxWindows = 1000 }) {
  const stuckBefore = new Date(now.getTime() - stuckAfterMs).toISOString();
  const problems = [];
  let scanned = 0;
  let accepted = 0;
  let outboxCursor = 0;
  let subCursor = 0;
  let windows = 0;
  let complete = false;
  while (windows < maxWindows) {
    const w = await store.reconcileWindow({ outboxCursor, subCursor, limit, nowIso: now.toISOString(), stuckBeforeIso: stuckBefore });
    problems.push(...w.problems);
    scanned += w.scanned;
    accepted += w.tallies?.accepted ?? 0;
    windows += 1;
    outboxCursor = w.nextOutboxCursor;
    subCursor = w.nextSubCursor;
    if (w.complete) { complete = true; break; }
  }
  return {
    checked_at: now.toISOString(),
    problems,
    // Tallies are counted over the rows this pass actually scanned; on a
    // complete pass they are totals, on an incomplete pass they are
    // partial and coverage says so.
    accepted,
    ok: complete && problems.length === 0,
    coverage: { scanned, windows, complete, outbox_cursor: outboxCursor, submissions_cursor: subCursor, limit_per_window: limit },
  };
}

// One scheduled window: advances the persisted cursor and returns the
// window's findings plus where coverage stands. Never claims health.
export async function reconcileOneWindow({ store, now = new Date(), stuckAfterMs = 30 * 60 * 1000, limit = 200 }) {
  const stuckBefore = new Date(now.getTime() - stuckAfterMs).toISOString();
  const snapshot = await store.getReconcileSnapshot();
  const { outboxCursor, subCursor } = snapshot;
  const w = await store.reconcileWindow({ outboxCursor, subCursor, limit, nowIso: now.toISOString(), stuckBeforeIso: stuckBefore });
  // Atomic revision fencing rejects stale scans; a caller may retry from a fresh snapshot.
  // This does not make the scanned source rows a snapshot or replace independent monitoring.
  let passCounts;
  try { passCounts = JSON.parse(snapshot.passFindingsJson); }
  catch { throw new Error('reconcile_state_invalid'); }
  if (!passCounts || typeof passCounts !== 'object' || Array.isArray(passCounts) ||
      Object.values(passCounts).some(value => !Number.isSafeInteger(value) || value < 0)) {
    throw new Error('reconcile_state_invalid');
  }
  for (const prob of w.problems) passCounts[prob.type] = (passCounts[prob.type] ?? 0) + 1;
  const passProblemTotal = Object.values(passCounts).reduce((a, b) => a + b, 0);
  await store.persistReconcileWindow({
    expectedRevision: snapshot.revision,
    outboxCursor: w.nextOutboxCursor,
    subCursor: w.nextSubCursor,
    coverageJson: JSON.stringify({ complete: w.complete, windowsScanned: w.scanned, at: now.toISOString() }),
    passFindingsJson: JSON.stringify(passCounts),
    summaryJson: w.complete ? JSON.stringify({ counts: passCounts, at: now.toISOString() }) : null,
    heartbeatIso: w.complete ? now.toISOString() : null,
  });
  return {
    checked_at: now.toISOString(),
    problems: w.problems,
    pass_problem_counts: passCounts,
    accepted: w.tallies?.accepted ?? 0,
    // Health is a property of the FULL pass: ok only when this window
    // completed the pass AND the accumulated findings for the entire
    // pass are empty. A clean final window after a bad earlier window
    // is not a clean pass.
    ok: w.complete && passProblemTotal === 0,
    coverage: { scanned: w.scanned, windows: 1, complete: w.complete, outbox_cursor: w.nextOutboxCursor, submissions_cursor: w.nextSubCursor, limit_per_window: limit },
  };
}
