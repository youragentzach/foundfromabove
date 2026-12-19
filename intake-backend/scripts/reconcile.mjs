// Standalone reconciliation runner. It is a check, not a monitor: it only
// detects problems when someone or something runs it, and no verified
// independent schedule exists to run it. Independent, bounded, always-on
// monitoring with its own alerting (a real dead-man switch) is a production
// BLOCKER; see LIMITATIONS.md. Locally this script reads the real file
// database the tests create; a production D1 read path does not exist.
//
// Usage: node scripts/reconcile.mjs <path-to-sqlite-db>
// Output: JSON report, counts and receipt IDs only. Exit code 1 on problems,
// 2 when the database cannot be read at all (the monitoring failure signal).
import { SqliteD1, applyMigrations } from "../src/sqlite-d1.js";
import { D1Store } from "../src/d1-store.js";
import { reconcile } from "../src/reconcile.js";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const dbPath = process.argv[2];
if (!dbPath) { console.error("usage: node scripts/reconcile.mjs <path-to-sqlite-db>"); process.exit(2); }
let store;
try {
  const d1 = new SqliteD1(dbPath);
  void applyMigrations; void join; void dirname; void fileURLToPath;
  store = new D1Store(d1);
  const report = await reconcile({ store, now: new Date() });
  console.log(JSON.stringify(report, null, 2));
  process.exit(report.ok ? 0 : 1);
} catch (err) {
  console.error(JSON.stringify({ error: "reconcile_unavailable", detail: String(err?.message ?? err) }));
  process.exit(2);
}
