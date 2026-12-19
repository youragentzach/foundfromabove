-- Found From Above intake v2, migration 0001 (Cloudflare D1 / SQLite dialect).
-- Provisional target only: this migration has never been applied anywhere.
-- Retention is NOT decided: no purge column, no default period, no deletion job.

CREATE TABLE submissions (
  receipt_id      TEXT PRIMARY KEY,
  form_type       TEXT NOT NULL CHECK (form_type IN ('search_request', 'pilot_application')),
  received_at     TEXT NOT NULL,
  idempotency_key TEXT NOT NULL UNIQUE,
  key_source      TEXT NOT NULL CHECK (key_source IN ('client', 'server_token')),
  data_hash       TEXT NOT NULL,
  ip_hmac         TEXT NOT NULL,
  data_json       TEXT NOT NULL
);
CREATE INDEX submissions_received_idx ON submissions (received_at);

-- Server issued one-intent tokens for the no-JavaScript pathway. Only the hash
-- of the token is stored. The token itself becomes the submission's
-- idempotency key, so the UNIQUE constraint above is the atomic guard when a
-- no-JS form is submitted, retried, or double posted.
CREATE TABLE form_tokens (
  token_hash   TEXT PRIMARY KEY,
  form_type    TEXT NOT NULL CHECK (form_type IN ('search_request', 'pilot_application')),
  issued_at    TEXT NOT NULL,
  expires_at   TEXT NOT NULL
);

CREATE TABLE notification_outbox (
  outbox_id        TEXT PRIMARY KEY,
  receipt_id       TEXT NOT NULL REFERENCES submissions (receipt_id),
  kind             TEXT NOT NULL DEFAULT 'operator_notification',
  status           TEXT NOT NULL CHECK (status IN ('pending', 'claimed', 'retry', 'accepted', 'dead')),
  attempts         INTEGER NOT NULL DEFAULT 0,
  next_attempt_at  TEXT NOT NULL,
  lease_owner      TEXT,
  lease_epoch      INTEGER NOT NULL DEFAULT 0,
  lease_expires_at TEXT,
  accepted_at      TEXT,
  provider_message_id TEXT,
  first_attempt_at TEXT,
  last_error       TEXT,
  created_at       TEXT NOT NULL DEFAULT '',
  payload_json     TEXT NOT NULL,
  UNIQUE (receipt_id, kind)
);
CREATE INDEX outbox_due_idx ON notification_outbox (status, next_attempt_at, lease_expires_at);

-- Bounded rate limiting state. bucket is an HMAC of the source address plus a
-- window label: no raw address is ever stored, and rows are pruned by window,
-- so this table cannot grow with traffic history.
CREATE TABLE rate_limits (
  bucket       TEXT PRIMARY KEY,
  window_start TEXT NOT NULL,
  count        INTEGER NOT NULL
);
CREATE INDEX rate_limits_window_idx ON rate_limits (window_start);
