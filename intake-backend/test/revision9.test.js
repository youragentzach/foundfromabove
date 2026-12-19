import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

import { loadForm } from "./form-harness.js";

// BEHAVIORAL tests for the staged forms' actual inline scripts, executed
// in the fake-DOM harness (test/form-harness.js). These assert storage,
// panel, and network effects of the real shipped script. The harness is
// not a browser; real-browser verification remains a blocker.

const HERE = dirname(fileURLToPath(import.meta.url));
const FORMS = [
  { file: join(HERE, "..", "forms", "request.html"), name: "request.html", edit: ["description", "Changed details"] },
  { file: join(HERE, "..", "forms", "apply.html"), name: "apply.html", edit: ["business_name", "Changed Business"] },
];
const RECEIPT = "FFA-20261219-TESTRECEIPT0000000000";

for (const { file, name, edit } of FORMS) {
  test(`${name}: a proven rollback with a clone possibly in flight preserves pending state and snapshot`, async () => {
    const tab = loadForm(file, {
      fetchHandler: async () => ({ status: 503, body: { error: "not_stored_confirmed" } }),
    });
    tab.setField("name", "TEST PERSON");
    const keyBefore = tab.key();
    await tab.submit();
    const pending = tab.pending();
    assert.ok(pending, "pending record must survive a not_stored_confirmed response");
    assert.equal(pending.key, keyBefore);
    assert.ok(pending.payload.includes("TEST+PERSON") || pending.payload.includes("TEST%20PERSON") || pending.payload.includes("name=TEST"), "snapshot retains the submitted entries");
    assert.equal(tab.key(), keyBefore, "the reference is not rotated or cleared");
    assert.ok(tab.panelHtml().includes("stays unresolved"));
    assert.ok(tab.panelHtml().includes('id="ffa-check"') && tab.panelHtml().includes('id="ffa-discard"'));
    assert.equal(tab.calls.length, 1);
    assert.ok(tab.calls[0].body.includes(`submission_id=${keyBefore}`), "the send carried this tab's key");
  });

  test(`${name}: status checks: absent keeps state, different keeps state, same confirms and clears`, async () => {
    let check = 0;
    const tab = loadForm(file, {
      fetchHandler: async ({ url }) => {
        if (url.includes("/intake/by-key")) {
          check += 1;
          if (check === 1) return { status: 404, body: { error: "not_found" } };
          if (check === 2) return { status: 200, body: { receipt_id: RECEIPT, match: "different" } };
          return { status: 200, body: { receipt_id: RECEIPT, match: "same" } };
        }
        return { status: 503, body: { error: "outcome_unknown" } };
      },
    });
    tab.setField("name", "TEST PERSON");
    await tab.submit();
    assert.ok(tab.pending(), "unknown outcome keeps pending");
    await tab.click("ffa-check");
    assert.ok(tab.panelHtml().includes("No submission is visible yet"), "absent check must not clear or confirm");
    assert.ok(tab.pending());
    // The absent-result panel offers no further check button (as in the
    // real page); the next check happens from a fresh page load, whose
    // reload panel wires the button again.
    const storage = tab.storage;
    const reloaded = loadForm(file, { storage, fetchHandler: async ({ url }) => {
      if (url.includes("/intake/by-key")) {
        check += 1;
        if (check === 2) return { status: 200, body: { receipt_id: RECEIPT, match: "different" } };
        return { status: 200, body: { receipt_id: RECEIPT, match: "same" } };
      }
      return { status: 503, body: { error: "outcome_unknown" } };
    } });
    await reloaded.click("ffa-check");
    assert.ok(reloaded.panelHtml().includes("different details"), "different-payload record must not be claimed as mine");
    assert.ok(reloaded.pending(), "different match keeps pending state");
    const reloaded2 = loadForm(file, { storage, fetchHandler: async ({ url }) => {
      if (url.includes("/intake/by-key")) return { status: 200, body: { receipt_id: RECEIPT, match: "same" } };
      return { status: 503, body: { error: "outcome_unknown" } };
    } });
    await reloaded2.click("ffa-check");
    assert.ok(reloaded2.panelHtml().includes("Your submission was received"));
    assert.equal(reloaded2.pending(), null, "only a same-payload match clears pending");
  });

  test(`${name}: explicit discard from the reload panel clears state and rotates the reference`, async () => {
    const storage = new Map();
    const first = loadForm(file, {
      storage,
      fetchHandler: async () => ({ status: 503, body: { error: "outcome_unknown" } }),
    });
    first.setField("name", "TEST PERSON");
    await first.submit();
    const oldKey = first.key();
    assert.ok(first.pending());
    // Reload: a fresh script instance over the same storage.
    const reloaded = loadForm(file, { storage, fetchHandler: async () => ({ status: 201, body: { receipt_id: RECEIPT } }) });
    assert.ok(reloaded.panelHtml().includes("still unresolved"), "reload must surface the unresolved record");
    await reloaded.click("ffa-discard");
    assert.equal(reloaded.pending(), null);
    assert.notEqual(reloaded.key(), oldKey, "discard mints a fresh reference for this tab");
    assert.ok(reloaded.panelHtml().includes("Discarded"));
  });

  test(`${name}: a 409 keeps the snapshot in conflict state, and start-new submits the details under a fresh reference`, async () => {
    let sends = 0;
    const tab = loadForm(file, {
      fetchHandler: async ({ url }) => {
        if (url.includes("/intake/by-key")) return { status: 404, body: { error: "not_found" } };
        sends += 1;
        if (sends === 1) return { status: 409, body: { error: "idempotency_key_conflict", receipt_id: RECEIPT } };
        return { status: 201, body: { receipt_id: RECEIPT } };
      },
    });
    tab.setField("name", "TEST PERSON");
    const oldKey = tab.key();
    await tab.submit();
    const pending = tab.pending();
    assert.ok(pending, "409 must not clear pending");
    assert.equal(pending.state, "conflict");
    assert.ok(tab.panelHtml().includes("A different submission is stored under this reference"));
    await tab.click("ffa-start-new");
    assert.equal(sends, 2, "start-new actually resubmits");
    const second = tab.calls.filter(c => !c.url.includes("by-key")).at(-1);
    assert.ok(!second.body.includes(`submission_id=${oldKey}`), "the new submission carries a fresh reference");
    assert.equal(tab.pending(), null, "the fresh submission's confirmed receipt clears state");
    assert.ok(tab.panelHtml().includes("Your submission is in"));
  });

  test(`${name}: editing while unresolved never sends the edit under the old key; the choice panel controls what happens`, async () => {
    const tab = loadForm(file, {
      fetchHandler: async () => ({ status: 503, body: { error: "outcome_unknown" } }),
    });
    tab.setField("name", "TEST PERSON");
    await tab.submit();
    assert.equal(tab.calls.length, 1);
    tab.setField(edit[0], edit[1]);
    await tab.submit();
    assert.equal(tab.calls.length, 1, "an edited submit must not hit the network under the old key");
    assert.ok(tab.panelHtml().includes("entries differ from the unresolved submission"));
    await tab.click("ffa-retry-orig");
    assert.equal(tab.calls.length, 2, "retry-original sends");
    assert.ok(!tab.calls[1].body.includes(encodeURIComponent(edit[1]).replace(/%20/g, "+")), "the retry resends the ORIGINAL snapshot, not the edit");
  });
}

test("clone occupancy: a second tab sharing storage and tab id is told not to reuse the reference, and can take its own", async () => {
  const { FakeBroadcastChannel } = await import("./form-harness.js");
  FakeBroadcastChannel.bus.clear();
  const storage = new Map();
  const handler = async () => ({ status: 503, body: { error: "outcome_unknown" } });
  const tab1 = loadForm(FORMS[0].file, { storage, fetchHandler: handler, broadcast: true });
  tab1.setField("name", "TEST PERSON");
  await tab1.submit();
  const tab1Key = tab1.key();
  // The clone: same storage (cloned sessionStorage), same tab id.
  const tab2 = loadForm(FORMS[0].file, { storage, fetchHandler: handler, broadcast: true });
  await tab2.flush();
  assert.ok(tab2.panelHtml().includes("duplicated from another tab"), "occupancy answer must warn the clone");
  await tab2.click("ffa-own");
  assert.notEqual(tab2.key(), tab1Key, "the clone gets its own reference when it chooses to");
});
