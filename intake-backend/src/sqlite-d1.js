// Local D1-compatible shim over node:sqlite (Node 24 built in, no installs).
// Implements only the surface d1-store.js uses: prepare().bind() with
// run()/first()/all(), and batch() as a real BEGIN/COMMIT transaction with
// rollback on any failure. Used for local review and tests against a real
// transactional SQLite database, including multi-connection worker races
// against a shared file. It is NOT D1: platform differences are listed in
// LIMITATIONS.md and must not be read as proven by these tests.

import { DatabaseSync } from "node:sqlite";
import { readFileSync } from "node:fs";

export function applyMigrations(db, migrationPaths) {
  for (const path of migrationPaths) db.exec(readFileSync(path, "utf8"));
}

class ShimStatement {
  constructor(db, sql, params = []) { this.db = db; this.sql = sql; this.params = params; }
  bind(...params) { return new ShimStatement(this.db, this.sql, params); }
  _prepare() { return this.db.prepare(this.sql); }
  async run() {
    const info = this._prepare().run(...this.params);
    return { success: true, meta: { changes: Number(info.changes) } };
  }
  async first() {
    const row = this._prepare().get(...this.params);
    return row ?? null;
  }
  async all() {
    const isSelectLike = /^\s*(SELECT|UPDATE|INSERT|DELETE)[\s\S]*RETURNING/i.test(this.sql) || /^\s*SELECT/i.test(this.sql);
    if (isSelectLike) {
      const rows = this._prepare().all(...this.params);
      return { success: true, results: rows, meta: { changes: 0 } };
    }
    const info = this._prepare().run(...this.params);
    return { success: true, results: [], meta: { changes: Number(info.changes) } };
  }
  // Used by batch(): execute synchronously inside the transaction.
  _execSync() {
    const stmt = this._prepare();
    if (/^\s*SELECT/i.test(this.sql)) return stmt.all(...this.params);
    const info = stmt.run(...this.params);
    return { changes: Number(info.changes) };
  }
}

export class SqliteD1 {
  constructor(path = ":memory:") {
    this.db = new DatabaseSync(path);
    this.db.exec("PRAGMA journal_mode = WAL;");
    this.db.exec("PRAGMA foreign_keys = ON;");
    this.db.exec("PRAGMA busy_timeout = 5000;");
  }
  prepare(sql) { return new ShimStatement(this.db, sql); }
  async batch(statements) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const results = [];
      for (const s of statements) results.push(s._execSync());
      this.db.exec("COMMIT");
      return results;
    } catch (err) {
      try { this.db.exec("ROLLBACK"); err.rolled_back_proven = true; } catch { /* already rolled back */ }
      throw err;
    }
  }
  close() { this.db.close(); }
}
