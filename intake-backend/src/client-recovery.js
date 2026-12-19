// Client recovery state machine for the staged JS forms. This module is the
// testable source of the logic; the standalone staging pages inline the same
// rules (they cannot import modules from the live site), and
// test/client-recovery.test.js asserts both the logic here and the presence
// of the corresponding behavior in both staged forms.
//
// The problem it solves: after an ambiguous outcome (timeout, lost
// response), a retry is only safe if it resends the IDENTICAL logical
// payload under the SAME key. Three realities break naive designs:
//   1. Reload: an in-memory snapshot dies with the page. So the snapshot is
//      kept in sessionStorage next to the key, and restored on load.
//   2. Edited or browser-restored fields after reload may differ from the
//      payload the in-flight write carries. First COMMIT wins, not first
//      invocation, so sending edited fields under the old key can make the
//      edit the stored submission and turn the original into a conflict.
//      While an outcome is unresolved, edits therefore trigger an explicit
//      choice, never a silent send.
//   3. A duplicated tab clones sessionStorage, so two tabs can inherit one
//      key for two genuinely different submissions. Occupancy detection
//      (BroadcastChannel in the pages; the `occupied` input here) marks the
//      clone: it must not reuse the key silently, and gets an explicit
//      start-my-own-submission path instead.
// If storage is unavailable, nothing can be assured across a reload: the
// form works in-page from memory, and an unresolved outcome degrades to
// status-only/manual reconciliation guidance, stated in the panel copy.
//
// Privacy of retained data: the snapshot holds the submitter's own form
// entries. sessionStorage is same-origin and tab-scoped, is never sent
// anywhere except back to the intake endpoint as the retry itself, and is
// cleared on a confirmed receipt, on an explicit discard, and when the tab
// closes. That tradeoff (keeping a copy of your own entries in your own tab
// so a retry can be byte-identical) is disclosed in the form copy.

export const STORAGE_KEYS = (kind) => ({
  key: `ffa_v2_submission_id_${kind}`,
  pending: `ffa_v2_pending_${kind}`,
  tab: `ffa_v2_tab_${kind}`,
});

export function makePending(key, serializedPayload) {
  return { key, payload: serializedPayload, state: "unknown" };
}

// Decide what a freshly loaded page may do.
// stored: the parsed pending record from sessionStorage, or null.
// ownTabId: this tab's stored tab id (survives reload, cloned by duplicate).
// occupied: true when another live tab answered with the same tab id.
export function decideOnLoad({ stored, ownTabId, occupied }) {
  if (!stored) return { action: "fresh" };
  if (occupied) return { action: "cloned_tab", pending: stored };
  if (stored.tabId && ownTabId && stored.tabId !== ownTabId) return { action: "cloned_tab", pending: stored };
  return { action: "resume_pending", pending: stored };
}

// Decide what a submit press may do.
// pending: the unresolved record, or null. currentSerialized: the form's
// current serialized fields (including the submission_id field set to the
// pending key when resuming).
export function decideOnSubmit({ pending, currentSerialized, storageAvailable }) {
  if (!pending) return { action: "send_new" };
  if (pending.payload === currentSerialized) return { action: "retry_identical", sendPayload: pending.payload };
  // Fields differ from the unresolved payload. Never send the edit under
  // the old key silently: first commit wins, and this edit could become
  // the stored submission. The user chooses explicitly.
  return { action: "require_choice", pendingPayload: pending.payload, editedPayload: currentSerialized, storageAvailable };
}

// After a confirmed outcome the retained state must be cleared.
export function isDefiniteOutcome(status, body) {
  if (status === 201 || (status === 200 && body?.duplicate)) return "confirmed";
  if (status === 409) return "conflict_kept_original";
  // A proven rollback proves THIS attempt's transaction did not commit.
  // It says nothing about an earlier timed-out attempt on the same key,
  // which may still commit. Callers must use resolveNotStored below, not
  // treat this as a definite end state.
  if (status === 503 && body?.error === "not_stored_confirmed") return "proven_not_stored_this_attempt";
  if (status === 400 || status === 422) return "refused_this_attempt";
  return "unknown";
}

// Decide what a not_stored_confirmed response means for retained state.
// The rollback proves THIS tab's attempt did not commit. It proves
// nothing about other copies of the form: pending.attempts and
// pending.unknownSeen are TAB-LOCAL counters, and a cloned or suspended
// tab sharing this key runs its own independent attempt that may still
// be in flight and may commit later. BroadcastChannel occupancy is best
// effort and cannot rule that out. Local "first attempt" history is
// therefore never treated as global: the snapshot is always preserved,
// and the record is cleared only by a payload-aware status confirmation
// (decideStatusCheck: match "same") or by an explicit user discard.
export function resolveNotStored(pending) {
  if (!pending) return { clear: true, reason: "no_pending" };
  return { clear: false, reason: "rollback_proves_this_attempt_only" };
}

// Decide what a status check result means for retained state.
// found: a record exists under the key. match: 'same' | 'different' |
// undefined (no comparison was supplied). Only a same-payload match may
// clear the pending record. A different-payload record means another
// payload won this key: the pending details stay, and the user is told a
// different submission holds the reference, with manual reconciliation as
// the path. No comparison means the check proved existence only.
export function decideStatusCheck({ found, match }) {
  if (!found) return { clear: false, action: "still_unknown" };
  if (match === "same") return { clear: true, action: "confirmed_mine" };
  if (match === "different") return { clear: false, action: "different_payload_holds_key" };
  return { clear: false, action: "exists_unverified" };
}
