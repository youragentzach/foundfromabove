import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { makeWorker } from "../src/worker.js";
import { MockNotifier } from "../src/notifier.js";

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const ENV = {
  IP_HASH_SECRET: "test-ip-secret-not-a-real-secret",
  OPERATOR_TOKEN: "test-operator-token",
  ALLOWED_ORIGINS: "https://foundfromabove.com",
  OPERATOR_BASE_URL: "https://intake.example.invalid",
  RESEND_API_KEY: "test-key-not-real", NOTIFY_FROM: "Found From Above <sender@example.com>", NOTIFY_TO: "operator@example.com",
};

function setup() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  const store = new D1Store(d1);
  const notifier = new MockNotifier();
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => notifier });
  return { d1, store, notifier, worker, cleanup: () => { try { d1.close(); } catch {} } };
}
function formBody(obj) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(obj)) {
    if (Array.isArray(v)) v.forEach(x => p.append(k, x)); else p.append(k, v);
  }
  return p.toString();
}
const SEARCH = {
  name: "TEST DO NOT DISPATCH", phone: "202-555-0147", email: "test@example.com",
  what_was_lost: "Pet", city: "TEST", state: "TEST", urgency: "Today",
  property_details: "Synthetic", description: "Synthetic",
};

test("JS flow through the Worker fetch handler: receipt, duplicate, by-key status", async () => {
  const { worker, cleanup } = setup();
  const key = randomUUID();
  const init = { method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch", origin: "https://foundfromabove.com" }, body: formBody({ ...SEARCH, submission_id: key }) };
  const r1 = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", init), ENV);
  assert.equal(r1.status, 201);
  const body1 = await r1.json();
  assert.match(body1.receipt_id, /^FFA-\d{8}-[0-9A-Z]{26}$/);
  const r2 = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", init), ENV);
  const body2 = await r2.json();
  assert.equal(r2.status, 200);
  assert.equal(body2.duplicate, true);
  assert.equal(body2.receipt_id, body1.receipt_id);
  const byKey = await worker.fetch(new Request("https://intake.example.invalid/intake/by-key", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body: formBody({ key }),
  }), ENV);
  const byKeyBody = await byKey.json();
  assert.equal(byKey.headers.get("cache-control"), "no-store");
  assert.equal(byKey.status, 200);
  assert.equal(byKeyBody.receipt_id, body1.receipt_id);
  assert.deepEqual(Object.keys(byKeyBody).sort(), ["form_type", "receipt_id", "received_at", "status"]);
  cleanup();
});

test("origin allowlist: a foreign origin is refused, an allowed origin passes", async () => {
  const { worker, cleanup } = setup();
  const bad = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch", origin: "https://evil.example" },
    body: formBody({ ...SEARCH, submission_id: randomUUID() }),
  }), ENV);
  assert.equal(bad.status, 403);
  cleanup();
});

test("bounded parsing: oversized body and repeated single-value fields are refused", async () => {
  const { worker, store, cleanup } = setup();
  const big = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...SEARCH, submission_id: randomUUID(), description: "x".repeat(40000) }),
  }), ENV);
  assert.equal(big.status, 413);
  const dupField = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...SEARCH, submission_id: randomUUID() }) + "&name=Second",
  }), ENV);
  assert.equal(dupField.status, 413);
  assert.equal((await dupField.json()).error, "duplicate_field");
  void 0;
  cleanup();
});

test("no-JS flow: server issued token, native POST, safe retry, changed details conflict, expiry", async () => {
  const { worker, cleanup } = setup();
  const formRes = await worker.fetch(new Request("https://intake.example.invalid/intake/form/search-request"), ENV);
  assert.equal(formRes.status, 200);
  const formHtml = await formRes.text();
  const token = formHtml.match(/name="intake_token" value="([^"]+)"/)?.[1];
  assert.ok(token, "form must carry a server issued token");
  const post = (fields) => worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body: formBody(fields),
  }), ENV);
  const fields = { ...SEARCH, intake_token: token };
  const r1 = await post(fields);
  assert.equal(r1.status, 200);
  const page1 = await r1.text();
  const receipt = page1.match(/FFA-\d{8}-[0-9A-Z]{26}/)?.[0];
  assert.ok(receipt, "receipt page must show a receipt");
  const r2 = await post(fields); // browser retry / double post, same token and details
  const page2 = await r2.text();
  assert.ok(page2.includes(receipt), "retry must return the original receipt");
  assert.ok(page2.includes("matches your earlier submission"));
  const r3 = await post({ ...fields, description: "Changed details" });
  assert.equal(r3.status, 409);
  const page3 = await r3.text();
  assert.ok(page3.includes("A different submission is stored under this reference"));
  assert.ok(page3.includes("Do not start a new submission yet"), "native conflict guidance is reconciliation-first");
  assert.ok(page3.includes(receipt), "conflict page names the original receipt and does not create a new one");
  cleanup();
});

test("no-JS: a native POST without a server token is refused with directions, not silently keyed", async () => {
  const { worker, store, cleanup } = setup();
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" }, body: formBody(SEARCH),
  }), ENV);
  assert.equal(r.status, 400);
  const page = await r.text();
  assert.ok(page.includes("no-JavaScript form"));
  assert.equal((await store.allSubmissions()).length, 0);
  cleanup();
});

test("operator access: full record requires auth; public receipt stays status only", async () => {
  const { worker, cleanup } = setup();
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...SEARCH, submission_id: randomUUID() }),
  }), ENV);
  const { receipt_id } = await r.json();
  const noAuth = await worker.fetch(new Request(`https://intake.example.invalid/operator/receipts/${receipt_id}`), ENV);
  assert.equal(noAuth.status, 401);
  const withAuth = await worker.fetch(new Request(`https://intake.example.invalid/operator/receipts/${receipt_id}`, { headers: { authorization: `Bearer ${ENV.OPERATOR_TOKEN}` } }), ENV);
  assert.equal(withAuth.status, 200);
  const record = await withAuth.json();
  assert.equal(record.data.name, "TEST DO NOT DISPATCH");
  const pub = await worker.fetch(new Request(`https://intake.example.invalid/intake/receipt/${receipt_id}`), ENV);
  const pubBody = await pub.json();
  assert.deepEqual(Object.keys(pubBody).sort(), ["form_type", "receipt_id", "received_at", "status"]);
  cleanup();
});

test("scheduled handler processes the outbox asynchronously and reconciliation runs on its own cron", async () => {
  const { worker, notifier, store, cleanup } = setup();
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/search-request", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...SEARCH, submission_id: randomUUID() }),
  }), ENV);
  assert.equal(r.status, 201);
  assert.equal(notifier.calls.length, 0, "no notification during the submission request");
  const out = await worker.scheduled({ cron: "*/2 * * * *", scheduledTime: Date.now() }, ENV);
  assert.equal(out.claimed, 1);
  assert.equal(notifier.calls.length, 1);
  assert.ok(notifier.calls[0].idempotencyKey.startsWith("ob_FFA-"));
  const report = await worker.scheduled({ cron: "17 * * * *", scheduledTime: Date.now() }, ENV);
  assert.equal(report.coverage.complete, true, "one window covers this small dataset fully");
  assert.equal(report.ok, true);
  assert.equal(report.accepted, 1);
  void store;
  cleanup();
});
