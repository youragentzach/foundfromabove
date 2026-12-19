// D1 store adapter. Written against the Cloudflare D1 client interface:
//   db.prepare(sql).bind(...params) -> { run(), first(), all() }
//   db.batch([stmt, ...])            -> transactional batch (see LIMITATIONS.md:
//                                       D1 batch atomicity is a platform claim
//                                       this local suite cannot prove)
// The local test shim (sqlite-d1.js) implements the same interface over
// node:sqlite with real transactions, so the SQL below is what gets tested.
//
// Error mapping: SQLite/D1 "UNIQUE constraint failed" becomes code
// "unique_violation". Anything else becomes code "storage_error" and is
// treated by callers as ambiguous until a read-back settles it.

function mapError(err) {
  const msg = String(err?.message ?? err);
  if (/UNIQUE constraint failed/i.test(msg)) { const e = new Error("unique_violation"); e.code = "unique_violation"; return e; }
  const e = new Error(msg);
  // Only a store that controls its transaction and executed a rollback can
  // set this (the local SQLite shim does). Real D1 errors never carry it,
  // so a definite non-storage answer is impossible from a D1 failure alone.
  e.code = err?.rolled_back_proven ? "rolled_back_proven" : "storage_error";
  return e;
}

export class D1Store {
  constructor(db) { this.db = db; }

  async createSubmissionWithOutbox(submission, outboxRow) {
    const s = this.db.prepare(
      `INSERT INTO submissions (receipt_id, form_type, received_at, idempotency_key, key_source, data_hash, ip_hmac, data_json)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
    ).bind(submission.receipt_id, submission.form_type, submission.received_at, submission.idempotency_key,
           submission.key_source, submission.data_hash, submission.ip_hmac, JSON.stringify(submission.data));
    const o = this.db.prepare(
      `INSERT INTO notification_outbox (outbox_id, receipt_id, kind, status, attempts, next_attempt_at, payload_json, created_at)
       VALUES (?, ?, ?, 'pending', 0, ?, ?, ?)`
    ).bind(outboxRow.outbox_id, outboxRow.receipt_id, outboxRow.kind, outboxRow.next_attempt_at, JSON.stringify(outboxRow.payload), outboxRow.created_at ?? outboxRow.next_attempt_at);
    try { await this.db.batch([s, o]); }
    catch (err) { throw mapError(err); }
    return submission.receipt_id;
  }

  async getByReceipt(receiptId) {
    const row = await this.db.prepare(`SELECT * FROM submissions WHERE receipt_id = ?`).bind(receiptId).first();
    return row ? { ...row, data: JSON.parse(row.data_json) } : null;
  }

  async getByIdempotencyKey(key) {
    const row = await this.db.prepare(`SELECT * FROM submissions WHERE idempotency_key = ?`).bind(key).first();
    return row ? { ...row, data: JSON.parse(row.data_json) } : null;
  }

  // Server issued no-JS intent tokens. Only hashes are stored.
  async issueToken(tokenHash, formType, issuedAt, expiresAt) {
    try {
      await this.db.prepare(`INSERT INTO form_tokens (token_hash, form_type, issued_at, expires_at) VALUES (?, ?, ?, ?)`)
        .bind(tokenHash, formType, issuedAt, expiresAt).run();
    } catch (err) { throw mapError(err); }
  }

  async getToken(tokenHash) {
    return await this.db.prepare(`SELECT * FROM form_tokens WHERE token_hash = ?`).bind(tokenHash).first();
  }

  // Atomic claim: one UPDATE statement selects and leases the batch, so two
  // workers cannot claim the same row. lease_epoch is the fencing token: it
  // increments on every claim, and write-backs must match the epoch they
  // claimed under. Note precisely what expiry does and does not do: an
  // expired lease makes the row claimable by another worker, but expiry
  // ALONE does not fence the old owner out; only an actual reclaim (which
  // bumps the epoch) does. Until then the original owner can still renew
  // or mark. The processor's pre-send checks, not expiry, are what stop a
  // send from beginning on a stale lease.
  async claimOutbox({ workerId, nowIso, leaseExpiresIso, limit }) {
    const stmt = this.db.prepare(
      `UPDATE notification_outbox
         SET status = 'claimed', lease_owner = ?, lease_epoch = lease_epoch + 1, lease_expires_at = ?
       WHERE outbox_id IN (
         SELECT outbox_id FROM notification_outbox
          WHERE next_attempt_at <= ?
            AND (status IN ('pending', 'retry') OR (status = 'claimed' AND lease_expires_at <= ?))
          ORDER BY next_attempt_at
          LIMIT ?
       )
       RETURNING *`
    ).bind(workerId, leaseExpiresIso, nowIso, nowIso, limit);
    const res = await stmt.all();
    return (res.results ?? []).map(r => ({ ...r, payload: JSON.parse(r.payload_json) }));
  }

  // 'accepted' means the provider accepted the send (we recorded its message
  // ID). It does NOT mean delivered: delivery is only knowable from provider
  // events, which are not implemented (see LIMITATIONS.md blockers).
  async markAccepted(outboxId, workerId, epoch, atIso, providerMessageId) {
    const res = await this.db.prepare(
      `UPDATE notification_outbox SET status = 'accepted', accepted_at = ?, provider_message_id = ?, lease_owner = NULL, lease_expires_at = NULL
        WHERE outbox_id = ? AND status = 'claimed' AND lease_owner = ? AND lease_epoch = ?`
    ).bind(atIso, providerMessageId ?? null, outboxId, workerId, epoch).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  async markFailed(outboxId, workerId, epoch, { attempts, nextAttemptAt, dead, error = null, releaseToPending = false }) {
    const res = await this.db.prepare(
      `UPDATE notification_outbox SET status = ?, attempts = ?, next_attempt_at = ?, last_error = ?, lease_owner = NULL, lease_expires_at = NULL
        WHERE outbox_id = ? AND status = 'claimed' AND lease_owner = ? AND lease_epoch = ?`
    ).bind(releaseToPending ? "pending" : (dead ? "dead" : "retry"), attempts, nextAttemptAt, error, outboxId, workerId, epoch).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  // Durably establish the first provider attempt time, fenced by owner and
  // epoch, BEFORE any external call is made. COALESCE means retries can
  // never move it. Callers must treat a false return, or a read-back that
  // does not show the timestamp on a row still owned by them, as a hard
  // stop: without a proven first-attempt time the provider idempotency
  // window cannot be reasoned about, so nothing may be sent.
  async establishFirstAttempt(outboxId, workerId, epoch, atIso) {
    const res = await this.db.prepare(
      `UPDATE notification_outbox SET first_attempt_at = COALESCE(first_attempt_at, ?)
        WHERE outbox_id = ? AND status = 'claimed' AND lease_owner = ? AND lease_epoch = ?`
    ).bind(atIso, outboxId, workerId, epoch).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  async getOutboxById(outboxId) {
    const row = await this.db.prepare(`SELECT * FROM notification_outbox WHERE outbox_id = ?`).bind(outboxId).first();
    return row ? { ...row, payload: JSON.parse(row.payload_json) } : null;
  }

  // Fenced lease renewal: same owner and epoch, later expiry. Deliberately
  // has NO elapsed-expiry predicate: renewal after nominal expiry is valid
  // while the epoch is unchanged (no reclaim happened), and invalid the
  // moment a reclaim bumps the epoch. Lets a worker processing a batch
  // serially keep later rows leased until their own send starts.
  async renewLease(outboxId, workerId, epoch, newExpiresIso) {
    const res = await this.db.prepare(
      `UPDATE notification_outbox SET lease_expires_at = ?
        WHERE outbox_id = ? AND status = 'claimed' AND lease_owner = ? AND lease_epoch = ?`
    ).bind(newExpiresIso, outboxId, workerId, epoch).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  // One-time payload freeze for rows enqueued while provider configuration
  // was missing. Atomic and fenced: applies only while the row is claimed
  // by this worker at this epoch, has no email yet, and has never been
  // attempted. After a first attempt the payload is immutable, so this can
  // never rewrite history under a key the provider may have seen.
  async freezePayload(outboxId, workerId, epoch, email, emailHash) {
    const res = await this.db.prepare(
      `UPDATE notification_outbox
          SET payload_json = json_set(payload_json, '$.email', json(?), '$.email_hash', ?)
        WHERE outbox_id = ? AND status = 'claimed' AND lease_owner = ? AND lease_epoch = ?
          AND first_attempt_at IS NULL
          AND json_extract(payload_json, '$.email') IS NULL`
    ).bind(JSON.stringify(email), emailHash, outboxId, workerId, epoch).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  // Acceptance observations: append-only evidence, deliberately NOT
  // fenced by lease or epoch. A worker whose mark was fenced out (lease
  // reclaimed) still saw the provider accept; losing that observation
  // would force a blind resend. Writing here never touches the outbox
  // row, so a stale worker cannot overwrite current state with it.
  async recordObservation({ outboxId, receiptId, providerMessageId, workerId, epoch, atIso, obsKey = null }) {
    // obsKey identifies the SEND, not the callback: every recorder of the
    // same send's outcome passes the same key, so the unique index makes
    // duplicate records of one acceptance idempotent, including the
    // ID-unknown case the nullable primary key could not deduplicate.
    // Callers without a send identity get a fresh key per call, so their
    // records are preserved as distinct observations, never collapsed.
    const key = obsKey ?? `unsent:${globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random()}`}`;
    const res = await this.db.prepare(
      `INSERT OR IGNORE INTO provider_observations (outbox_id, receipt_id, provider_message_id, observed_by, observed_epoch, observed_at, obs_key)
       VALUES (?, ?, ?, ?, ?, ?, ?)`
    ).bind(outboxId, receiptId, providerMessageId ?? null, workerId, epoch ?? null, atIso, key).run();
    return (res.meta?.changes ?? res.changes ?? 0) === 1;
  }

  // Bounded read: at most 11 rows. Eleven means "more than we reason
  // about": correlation treats overflow as uncertainty and escalates.
  async getObservations(outboxId) {
    const res = await this.db.prepare(
      `SELECT * FROM provider_observations WHERE outbox_id = ? ORDER BY observed_at LIMIT 11`
    ).bind(outboxId).all();
    return res.results ?? [];
  }

  // Decide what a row's observations justify, conservatively:
  // - no observations: nothing to correlate.
  // - exactly one distinct non-null provider ID: mark with that ID. A
  //   NULL-ID observation alongside it is an acceptance of the same
  //   logical send (same outbox row, same provider idempotency key)
  //   whose ID was not captured; the known ID is the correlation, and
  //   picking observations[0] by time could wrongly choose the NULL.
  // - only NULL-ID observations: mark accepted with a NULL ID. The
  //   acceptance is real evidence; the missing ID is surfaced by
  //   reconciliation (accepted_without_provider_id), not hidden.
  // - two or more distinct non-null IDs, or an overflowed read:
  //   competing or uncertain evidence. Escalate; never guess.
  async correlateObservation(outboxId) {
    const observations = await this.getObservations(outboxId);
    if (observations.length === 0) return { action: "none", observations };
    if (observations.length > 10) return { action: "escalate", reason: "observation_overflow", observations };
    const ids = [...new Set(observations.map(o => o.provider_message_id).filter(Boolean))];
    if (ids.length > 1) return { action: "escalate", reason: "competing_provider_observations", observations };
    return { action: "mark", providerMessageId: ids[0] ?? null, observations };
  }

  async pruneExpiredTokens(nowIso, limit = 500) {
    const res = await this.db.prepare(`DELETE FROM form_tokens WHERE token_hash IN (SELECT token_hash FROM form_tokens WHERE expires_at <= ? LIMIT ?)`).bind(nowIso, limit).run();
    return res.meta?.changes ?? 0;
  }

  // LEGACY whole-table reconciliation scan. Its LIMIT clauses cap only
  // the problem rows RETURNED, not the rows EXAMINED: the COUNT subqueries
  // and the anti-join orphan checks read every row in both tables on every
  // run, so its D1 rows-read cost grows linearly with table size. It is
  // retained only for small one-off checks. The scheduled path is the
  // windowed scan (reconcileWindow below), whose examined rows are
  // bounded per run. Actual query plans and D1 rows-read for either path
  // are UNVERIFIED on the real platform and are a cutover blocker
  // (LIMITATIONS.md item 17).
  async reconcileScan({ nowIso, stuckBeforeIso, limit = 200 }) {
    const countsRow = await this.db.prepare(
      `SELECT (SELECT COUNT(*) FROM submissions) AS submissions_total,
              (SELECT COUNT(*) FROM submissions WHERE form_type = 'search_request') AS search_request,
              (SELECT COUNT(*) FROM submissions WHERE form_type = 'pilot_application') AS pilot_application,
              (SELECT COUNT(*) FROM notification_outbox WHERE status = 'accepted') AS accepted`
    ).first();
    const problems = [];
    const collect = async (type, sql, params) => {
      const res = await this.db.prepare(sql).bind(...params).all();
      for (const r of (res.results ?? [])) problems.push({ type, ...r });
    };
    await collect("submission_without_outbox",
      `SELECT s.receipt_id FROM submissions s LEFT JOIN notification_outbox o ON o.receipt_id = s.receipt_id WHERE o.outbox_id IS NULL LIMIT ?`, [limit]);
    await collect("notification_dead",
      `SELECT receipt_id, attempts, last_error FROM notification_outbox WHERE status = 'dead' LIMIT ?`, [limit]);
    await collect("provider_window_expired",
      `SELECT receipt_id, attempts FROM notification_outbox WHERE last_error = 'provider_idempotency_window_expired' LIMIT ?`, [limit]);
    await collect("lease_expired_uncompleted",
      `SELECT receipt_id, lease_owner FROM notification_outbox WHERE status = 'claimed' AND lease_expires_at <= ? LIMIT ?`, [nowIso, limit]);
    await collect("notification_stuck",
      `SELECT s.receipt_id, o.status FROM submissions s JOIN notification_outbox o ON o.receipt_id = s.receipt_id
        WHERE o.kind = 'operator_notification' AND o.status NOT IN ('accepted', 'dead') AND s.received_at <= ? LIMIT ?`, [stuckBeforeIso, limit]);
    await collect("outbox_without_submission",
      `SELECT o.receipt_id FROM notification_outbox o LEFT JOIN submissions s ON s.receipt_id = o.receipt_id WHERE o.kind = 'operator_notification' AND s.receipt_id IS NULL LIMIT ?`, [limit]);
    await collect("payload_unfrozen",
      `SELECT receipt_id FROM notification_outbox WHERE status IN ('pending', 'retry', 'claimed') AND json_extract(payload_json, '$.email') IS NULL LIMIT ?`, [limit]);
    await collect("accepted_without_provider_id",
      `SELECT receipt_id FROM notification_outbox WHERE status = 'accepted' AND (provider_message_id IS NULL OR provider_message_id = '') LIMIT ?`, [limit]);
    await collect("provider_not_configured",
      `SELECT receipt_id FROM notification_outbox WHERE last_error = 'provider_not_configured' LIMIT ?`, [limit]);
    return { counts: countsRow, problems };
  }

  // Windowed reconciliation: examines at most `limit` outbox rows (by
  // rowid cursor) plus the matching submission lookups for those rows, and
  // reports exactly what it covered. Rows examined per call is bounded by
  // `limit`, unlike reconcileScan above, whose whole-table COUNTs and
  // anti-join checks examine every row on every run (kept only for small
  // one-off checks; its cost grows with the tables and it must not be
  // described as flat). Problem predicates are evaluated per scanned row,
  // including submission_without_outbox via the indexed receipt lookup.
  async reconcileWindow({ outboxCursor = 0, subCursor = 0, limit = 200, nowIso, stuckBeforeIso }) {
    const res = await this.db.prepare(
      `SELECT rowid AS _rid, * FROM notification_outbox WHERE rowid > ? ORDER BY rowid LIMIT ?`
    ).bind(outboxCursor, limit).all();
    const rows = res.results ?? [];
    const problems = [];
    let nextOutbox = outboxCursor;
    for (const r of rows) {
      nextOutbox = Math.max(nextOutbox, r._rid);
      let payload = {};
      try { payload = JSON.parse(r.payload_json); } catch {}
      const sub = await this.db.prepare(`SELECT receipt_id, received_at FROM submissions WHERE receipt_id = ?`).bind(r.receipt_id).first();
      if (!sub && r.kind === "operator_notification") problems.push({ type: "outbox_without_submission", receipt_id: r.receipt_id });
      if (r.status === "dead") problems.push({ type: "notification_dead", receipt_id: r.receipt_id, attempts: r.attempts, last_error: r.last_error });
      if (r.last_error === "provider_idempotency_window_expired") problems.push({ type: "provider_window_expired", receipt_id: r.receipt_id, attempts: r.attempts });
      if (r.last_error === "provider_not_configured") problems.push({ type: "provider_not_configured", receipt_id: r.receipt_id });
      if (r.last_error === "observation_read_failed") problems.push({ type: "observation_read_failed", receipt_id: r.receipt_id });
      if (r.status === "claimed" && r.lease_expires_at && r.lease_expires_at <= nowIso) problems.push({ type: "lease_expired_uncompleted", receipt_id: r.receipt_id, lease_owner: r.lease_owner });
      if (["pending", "retry", "claimed"].includes(r.status) && !payload.email) problems.push({ type: "payload_unfrozen", receipt_id: r.receipt_id });
      if (r.status === "accepted" && !r.provider_message_id) problems.push({ type: "accepted_without_provider_id", receipt_id: r.receipt_id });
      if (sub && r.kind === "operator_notification" && !["accepted", "dead"].includes(r.status) && sub.received_at <= stuckBeforeIso) problems.push({ type: "notification_stuck", receipt_id: r.receipt_id, status: r.status });
      const observations = await this.getObservations(r.outbox_id);
      if (observations.length > 0 && r.status !== "accepted") problems.push({ type: "accepted_observation_unmarked", receipt_id: r.receipt_id, provider_message_id: observations[0].provider_message_id });
      const distinctIds = new Set(observations.map(o => o.provider_message_id).filter(Boolean));
      if (distinctIds.size > 1) problems.push({ type: "competing_provider_observations", receipt_id: r.receipt_id, provider_message_ids: [...distinctIds] });
      if (distinctIds.size >= 1 && observations.some(o => !o.provider_message_id)) problems.push({ type: "unresolved_null_observation", receipt_id: r.receipt_id, provider_message_ids: [...distinctIds], note: "a distinct send was accepted with its provider ID uncaptured; operator correlation required, not proof of a duplicate" });
      if (observations.length > 10) problems.push({ type: "observation_overflow", receipt_id: r.receipt_id });
    }
    const sres = await this.db.prepare(
      `SELECT rowid AS _rid, receipt_id FROM submissions WHERE rowid > ? ORDER BY rowid LIMIT ?`
    ).bind(subCursor, limit).all();
    const srows = sres.results ?? [];
    let nextSub = subCursor;
    for (const s of srows) {
      nextSub = Math.max(nextSub, s._rid);
      const o = await this.db.prepare(`SELECT outbox_id FROM notification_outbox WHERE receipt_id = ? LIMIT 1`).bind(s.receipt_id).first();
      if (!o) problems.push({ type: "submission_without_outbox", receipt_id: s.receipt_id });
    }
    const complete = rows.length < limit && srows.length < limit;
    const tallies = { accepted: rows.filter(r => r.status === "accepted").length };
    return { problems, scanned: rows.length + srows.length, tallies, nextOutboxCursor: complete ? 0 : nextOutbox, nextSubCursor: complete ? 0 : nextSub, complete };
  }

  async setState(key, value) {
    await this.db.prepare(
      `INSERT INTO reconcile_state (key, value) VALUES (?, ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`
    ).bind(key, value).run();
  }

  async getState(key) {
    const row = await this.db.prepare(`SELECT value FROM reconcile_state WHERE key = ?`).bind(key).first();
    return row?.value ?? null;
  }

  // Read revision, cursors and accumulator in one statement.
  async getReconcileSnapshot() {
    const res = await this.db.prepare(`SELECT key, value FROM reconcile_state
      WHERE key IN ('reconcile_revision', 'outbox_cursor', 'submissions_cursor', 'pass_findings')`).all();
    if (!Array.isArray(res.results)) throw new Error('reconcile_state_unavailable');
    const state = Object.fromEntries(res.results.map(row => [row.key, row.value]));
    return {
      revision: state.reconcile_revision ?? null,
      outboxCursor: Number(state.outbox_cursor) || 0,
      subCursor: Number(state.submissions_cursor) || 0,
      passFindingsJson: state.pass_findings ?? '{}'
    };
  }

  async getReconcileCursors() {
    const { outboxCursor, subCursor } = await this.getReconcileSnapshot();
    return { outboxCursor, subCursor };
  }

  // Fence every write with a unique revision in the same atomic batch.
  async persistReconcileWindow({ expectedRevision, outboxCursor, subCursor, coverageJson, passFindingsJson, summaryJson = null, heartbeatIso = null }) {
    if (expectedRevision !== null && typeof expectedRevision !== 'string') throw new Error('reconcile_revision_invalid');
    const revision = crypto.randomUUID();
    const claim = this.db.prepare(`INSERT INTO reconcile_state (key, value)
      SELECT 'reconcile_revision', ?
      WHERE ? IS NULL OR EXISTS (SELECT 1 FROM reconcile_state WHERE key = 'reconcile_revision' AND value = ?)
      ON CONFLICT(key) DO UPDATE SET value = excluded.value
      WHERE reconcile_state.value = ?`).bind(revision, expectedRevision, expectedRevision, expectedRevision);
    const upsert = (key, value) => this.db.prepare(`INSERT INTO reconcile_state (key, value)
      SELECT ?, ? WHERE EXISTS (SELECT 1 FROM reconcile_state WHERE key = 'reconcile_revision' AND value = ?)
      ON CONFLICT(key) DO UPDATE SET value = excluded.value`).bind(key, value, revision);
    const stmts = [
      claim,
      upsert('outbox_cursor', String(outboxCursor)),
      upsert('submissions_cursor', String(subCursor)),
      upsert('coverage', coverageJson),
      upsert('pass_findings', summaryJson !== null ? '{}' : passFindingsJson)
    ];
    if (summaryJson !== null) {
      stmts.push(upsert('findings_summary', summaryJson));
      stmts.push(upsert('hb_reconcile_pass', heartbeatIso));
    }
    const results = await this.db.batch(stmts);
    const changes = results?.[0]?.meta?.changes ?? results?.[0]?.changes;
    if (changes === 0) throw new Error('reconcile_conflict');
    if (changes !== 1) throw new Error('reconcile_handoff_unknown');
  }

  async allSubmissions() {
    const res = await this.db.prepare(`SELECT * FROM submissions ORDER BY received_at`).all();
    return (res.results ?? []).map(r => ({ ...r, data: JSON.parse(r.data_json) }));
  }

  async allOutbox() {
    const res = await this.db.prepare(`SELECT * FROM notification_outbox ORDER BY next_attempt_at`).all();
    return (res.results ?? []).map(r => ({ ...r, payload: JSON.parse(r.payload_json) }));
  }

  // Bounded rate limiting: one atomic upsert per check against D1 (shared
  // across every Worker isolate, unlike an in-process map), keyed by an HMAC
  // bucket, pruned by window. Returns true when this request is within limit.
  async rateLimitAllow(bucket, windowStartIso, max) {
    const stmt = this.db.prepare(
      `INSERT INTO rate_limits (bucket, window_start, count) VALUES (?, ?, 1)
       ON CONFLICT(bucket) DO UPDATE SET count = count + 1
       RETURNING count`
    ).bind(bucket, windowStartIso);
    const row = await stmt.first();
    return (row?.count ?? 1) <= max;
  }

  // Bounded cleanup, called from the reconciliation schedule, never from a
  // request: deletes at most `limit` expired buckets per call using the
  // window_start index. The previous design ran an unbounded DELETE on
  // every rate limit check; that is removed. Note what this does NOT solve:
  // quota and edge abuse control (many distinct addresses in one window,
  // distributed floods) are platform concerns and are listed as a blocker
  // in LIMITATIONS.md, not claimed as handled here.
  async pruneRateLimits(beforeWindowIso, limit = 500) {
    const res = await this.db.prepare(
      `DELETE FROM rate_limits WHERE bucket IN (SELECT bucket FROM rate_limits WHERE window_start < ? LIMIT ?)`
    ).bind(beforeWindowIso, limit).run();
    return res.meta?.changes ?? 0;
  }
}
