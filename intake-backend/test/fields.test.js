import { test } from "node:test";
import assert from "node:assert/strict";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";

import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { handleSubmission } from "../src/intake.js";
import { makeWorker } from "../src/worker.js";
import { MockNotifier } from "../src/notifier.js";

// Field fidelity tests against the ACTUAL live apply.html field contract,
// verified from the live repository source on 2026-12-19:
//   service_deer_recovery, service_pet_search, service_livestock_recovery,
//   service_herd_survey: distinct checkbox names, value "Yes" when checked,
//   absent when unchecked. part_107 and insured: "Yes"/"No" or absent.
// The local site snapshot in hidden_files/site/ is stale on this point (it
// still shows a services_offered group); the live source governs.

const HERE = dirname(fileURLToPath(import.meta.url));
const MIGRATIONS = [join(HERE, "..", "migrations", "0001_init.sql"), join(HERE, "..", "migrations", "0002_reconcile_state.sql"), join(HERE, "..", "migrations", "0003_observations.sql"), join(HERE, "..", "migrations", "0004_observation_identity.sql")];
const ENV = {
  IP_HASH_SECRET: "test-ip-secret-not-a-real-secret",
  OPERATOR_TOKEN: "test-operator-token",
  ALLOWED_ORIGINS: "https://foundfromabove.com",
  OPERATOR_BASE_URL: "https://intake.example.invalid",
};
const PILOT_BASE = {
  name: "TEST DO NOT ENROLL", phone: "202-555-0147", email: "test@example.com",
  business_name: "Test Drones LLC", city: "TEST", state: "TEST",
  service_radius_miles: "60", aircraft_and_thermal_camera: "DJI Matrice 4T",
  typical_pricing: "$350", website_or_social: "https://example.com", anything_else: "Synthetic",
};

function setup() {
  const d1 = new SqliteD1(":memory:");
  applyMigrations(d1.db, MIGRATIONS);
  const store = new D1Store(d1);
  const worker = makeWorker({ storeFactory: () => store, notifierFactory: () => new MockNotifier() });
  return { store, worker, cleanup: () => { try { d1.close(); } catch {} } };
}
function formBody(obj) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(obj)) if (v !== undefined) p.append(k, v);
  return p.toString();
}
async function submitPilot(store, fields) {
  return handleSubmission({ store, formType: "pilot_application", fields: { ...fields, submission_id: randomUUID() }, ip: "203.0.113.70", ipSecret: ENV.IP_HASH_SECRET, mode: "fetch" });
}

test("multiple services checked: each is stored as Yes, the rest as null", async () => {
  const { store, cleanup } = setup();
  const r = await submitPilot(store, { ...PILOT_BASE, service_deer_recovery: "Yes", service_livestock_recovery: "Yes", service_herd_survey: "Yes", part_107: "Yes", insured: "No" });
  assert.equal(r.status, 201);
  const row = await store.getByReceipt(r.body.receipt_id);
  assert.equal(row.data.service_deer_recovery, "Yes");
  assert.equal(row.data.service_pet_search, null);
  assert.equal(row.data.service_livestock_recovery, "Yes");
  assert.equal(row.data.service_herd_survey, "Yes");
  assert.equal(row.data.part_107, "Yes");
  assert.equal(row.data.insured, "No");
  assert.equal(row.data.services_offered, undefined, "no synthetic services_offered field may appear in the record");
  cleanup();
});

test("no services checked and radios unanswered: all four services null, radios empty", async () => {
  const { store, cleanup } = setup();
  const r = await submitPilot(store, { ...PILOT_BASE });
  assert.equal(r.status, 201);
  const row = await store.getByReceipt(r.body.receipt_id);
  assert.deepEqual(
    [row.data.service_deer_recovery, row.data.service_pet_search, row.data.service_livestock_recovery, row.data.service_herd_survey],
    [null, null, null, null],
  );
  assert.equal(row.data.part_107, "");
  assert.equal(row.data.insured, "");
  cleanup();
});

test("a service value other than Yes is rejected, and a repeated service field is refused by the parser", async () => {
  const { store, worker, cleanup } = setup();
  const bad = await submitPilot(store, { ...PILOT_BASE, service_pet_search: "Pet search" });
  assert.equal(bad.status, 422);
  assert.ok(bad.body.errors.includes("service_pet_search_invalid"));
  const repeated = await worker.fetch(new Request("https://intake.example.invalid/intake/pilot-application", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...PILOT_BASE, service_deer_recovery: "Yes", submission_id: randomUUID() }) + "&service_deer_recovery=Yes",
  }), ENV);
  assert.equal(repeated.status, 413);
  assert.equal((await repeated.json()).error, "duplicate_field");
  cleanup();
});

test("JS flow through the Worker: checked boxes arrive under their distinct names", async () => {
  const { worker, store, cleanup } = setup();
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/pilot-application", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded", "x-intake-mode": "fetch" },
    body: formBody({ ...PILOT_BASE, service_pet_search: "Yes", service_herd_survey: "Yes", part_107: "No", insured: "Yes", submission_id: randomUUID() }),
  }), ENV);
  assert.equal(r.status, 201);
  const row = await store.getByReceipt((await r.json()).receipt_id);
  assert.equal(row.data.service_pet_search, "Yes");
  assert.equal(row.data.service_herd_survey, "Yes");
  assert.equal(row.data.service_deer_recovery, null);
  assert.equal(row.data.service_livestock_recovery, null);
  cleanup();
});

test("native no-JS flow: the Worker-served form uses the live checkbox names and stores them faithfully", async () => {
  const { worker, store, cleanup } = setup();
  const formRes = await worker.fetch(new Request("https://intake.example.invalid/intake/form/pilot-application"), ENV);
  const formHtml = await formRes.text();
  for (const n of ["service_deer_recovery", "service_pet_search", "service_livestock_recovery", "service_herd_survey"]) {
    assert.ok(formHtml.includes(`name="${n}" value="Yes"`), `no-JS form must use live field ${n}`);
  }
  assert.ok(!formHtml.includes("services_offered"));
  const token = formHtml.match(/name="intake_token" value="([^"]+)"/)?.[1];
  assert.ok(token);
  const r = await worker.fetch(new Request("https://intake.example.invalid/intake/pilot-application", {
    method: "POST", headers: { "content-type": "application/x-www-form-urlencoded" },
    body: formBody({ ...PILOT_BASE, service_deer_recovery: "Yes", service_pet_search: "Yes", part_107: "Yes", insured: "Yes", intake_token: token }),
  }), ENV);
  assert.equal(r.status, 200);
  const receipt = (await r.text()).match(/FFA-\d{8}-[0-9A-Z]{26}/)?.[0];
  const row = await store.getByReceipt(receipt);
  assert.equal(row.data.service_deer_recovery, "Yes");
  assert.equal(row.data.service_pet_search, "Yes");
  assert.equal(row.data.service_livestock_recovery, null);
  assert.equal(row.data.service_herd_survey, null);
  cleanup();
});

test("staging apply.html (built from the live source) carries the distinct live checkbox names", async () => {
  const { readFileSync } = await import("node:fs");
  const html = readFileSync(join(HERE, "..", "forms", "apply.html"), "utf8");
  for (const n of ["service_deer_recovery", "service_pet_search", "service_livestock_recovery", "service_herd_survey"]) {
    assert.ok(html.includes(`name="${n}" value="Yes"`), `staging form missing ${n}`);
  }
  assert.ok(!html.includes("services_offered"));
});
