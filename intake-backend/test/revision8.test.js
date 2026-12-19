import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission, statusByKey } from "../src/intake.js";
import worker from "../src/worker.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const SECRET = "test-ip-secret-not-a-real-secret";
const SEARCH = { name: "TEST", phone: "202-555-0147", email: "t@example.com", what_was_lost: "Pet", city: "C", state: "S" };
const ENV = { IP_HASH_SECRET: SECRET, OPERATOR_TOKEN: "op", ALLOWED_ORIGINS: "https://foundfromabove.com,https://intake.foundfromabove.com", OPERATOR_BASE_URL: "https://intake.example.invalid", RESEND_API_KEY: "k", NOTIFY_FROM: "F", NOTIFY_TO: "T" };

function memStore() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  return { store: new D1Store(d1), d1, cleanup: () => { try { d1.close(); } catch {} } };
}
function wrap(store, overrides) {
  const w = Object.create(Object.getPrototypeOf(store));
  Object.assign(w, store);
  for (const k of ["createSubmissionWithOutbox", "getByIdempotencyKey", "rateLimitAllow", "getToken"]) if (!overrides[k]) w[k] = (...a) => store[k](...a);
  Object.assign(w, overrides);
  return w;
}

// ---------- cross-tab not_stored: one copy rolls back, another commits later ----------

test("cross-tab: tab A's proven rollback does not settle the reference while tab B's copy of the same key commits later", async () => {
  const { store, cleanup } = memStore();
  const key = randomUUID();
  let release; const gate = new Promise(r => { release = r; });
  let call = 0;
  const tabB = wrap(store, {
    createSubmissionWithOutbox: async (s, o) => { call += 1; if (call === 1) { await gate; } return store.createSubmissionWithOutbox(s, o); },
  });
  const tabA = wrap(store, {
    createSubmissionWithOutbox: async () => { const e = new Error("rolled back"); e.code = "rolled_back_proven"; throw e; },
  });
  // Tab B (the clone) starts first; its write is in flight.
  const pB = handleSubmission({ store: tabB, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch" });
  // Tab A attempts and its own transaction provably rolls back.
  const rA = await handleSubmission({ store: tabA, formType: "search_request", fields: { ...SEARCH, submission_id: key }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch" });
  assert.equal(rA.body.error, "not_stored_confirmed", "A's own rollback is proven, and that is all it proves");
  // Before B lands, a status check sees nothing: absence is not proof either.
  const mid = await statusByKey({ store, key, compareFields: SEARCH });
  assert.equal(mid.status, 404);
  release();
  const rB = await pB;
  assert.equal(rB.status, 201, "B's independent attempt commits after A's rollback");
  // A's payload-aware check now confirms with a same-payload match: only
  // THIS may clear A's pending state.
  const after = await statusByKey({ store, key, compareFields: SEARCH });
  assert.equal(after.body.match, "same");
  // With different details in B, A's check must refuse to clear.
  const { store: store2, cleanup: cleanup2 } = memStore();
  const key2 = randomUUID();
  let release2; const gate2 = new Promise(r => { release2 = r; });
  let call2 = 0;
  const tabB2 = wrap(store2, { createSubmissionWithOutbox: async (s, o) => { call2 += 1; if (call2 === 1) { await gate2; } return store2.createSubmissionWithOutbox(s, o); } });
  const pB2 = handleSubmission({ store: tabB2, formType: "search_request", fields: { ...SEARCH, name: "TAB B DETAILS", submission_id: key2 }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch" });
  const rA2 = await handleSubmission({ store: tabA2(store2), formType: "search_request", fields: { ...SEARCH, submission_id: key2 }, ip: "203.0.113.1", ipSecret: SECRET, mode: "fetch" });
  assert.equal(rA2.body.error, "not_stored_confirmed");
  release2();
  await pB2;
  const after2 = await statusByKey({ store: store2, key: key2, compareFields: SEARCH });
  assert.equal(after2.body.match, "different", "A's details are not the stored ones; A's pending must survive");
  cleanup(); cleanup2();
  function tabA2(s) { return wrap(s, { createSubmissionWithOutbox: async () => { const e = new Error("rolled back"); e.code = "rolled_back_proven"; throw e; } }); }
});

test("STATIC TEXT ASSERTIONS ONLY (not behavioral proof): both staged forms contain the conservative not_stored wording and no automatic-clear text", async () => {
  for (const name of ["request.html", "apply.html"]) {
    const html = readFileSync(join(HERE, "..", "forms", name), "utf8");
    assert.ok(html.includes("the reference stays unresolved"), name);
    assert.ok(html.includes("Discard this reference (only if no other copy of this form is open)"), name);
    assert.ok(!html.includes("first attempt under this reference and its rollback is proven"), name);
  }
});

// ---------- parseFormBody: null, unsupported, and failing bodies ----------

test("parser: a null body, a JSON body, and a stream that fails mid-read are controlled no-store responses, with CORS where the route promises it", async () => {
  const { store, cleanup } = memStore();
  const env = { ...ENV, DB: store.db };
  const url = "https://intake.foundfromabove.com/intake/search-request";
  const headers = { origin: "https://foundfromabove.com", "x-intake-mode": "fetch" };

  const nullRes = await worker.fetch(new Request(url, { method: "POST", headers }), env, {});
  assert.equal(nullRes.status, 400);
  assert.equal((await nullRes.json()).error, "null_body");
  assert.equal(nullRes.headers.get("access-control-allow-origin"), "https://foundfromabove.com");

  const jsonRes = await worker.fetch(new Request(url, { method: "POST", headers: { ...headers, "content-type": "application/json" }, body: JSON.stringify(SEARCH) }), env, {});
  assert.equal(jsonRes.status, 415);
  assert.equal((await jsonRes.json()).error, "unsupported_content_type");
  assert.equal(jsonRes.headers.get("access-control-allow-origin"), "https://foundfromabove.com");

  const failing = new ReadableStream({ pull(controller) { controller.error(new Error("stream_broke")); } });
  const failRes = await worker.fetch(new Request(url, { method: "POST", headers: { ...headers, "content-type": "application/x-www-form-urlencoded" }, body: failing, duplex: "half" }), env, {});
  assert.equal(failRes.status, 400);
  assert.equal((await failRes.json()).error, "body_read_failed");

  assert.equal((await store.allSubmissions()).length, 0, "none of these attempts stored anything");
  cleanup();
});

test("parser: a native (no-JS) unreadable body gets an uncertainty-preserving page, not a bare error", async () => {
  const { store, cleanup } = memStore();
  const env = { ...ENV, DB: store.db };
  const res = await worker.fetch(new Request("https://intake.foundfromabove.com/intake/search-request", {
    method: "POST", headers: { "content-type": "application/json", origin: "https://intake.foundfromabove.com" }, body: "{}",
  }), env, {});
  assert.equal(res.status, 415);
  const text = await res.text();
  assert.ok(text.includes("nothing was saved for THIS attempt"));
  assert.ok(text.includes("remains unresolved"), "an earlier ambiguous attempt is not settled by this failure");
  cleanup();
});
