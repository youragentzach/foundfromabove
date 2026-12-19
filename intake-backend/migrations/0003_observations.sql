-- Durable provider acceptance observations. An observation is EVIDENCE,
-- not row state: it is written by whichever worker saw the provider
-- accept, is never fenced by a lease (a stale worker's evidence must not
-- be lost just because its mark was), and never overwrites the outbox
-- row. Later claims reconcile observations against the row before any
-- resend. Multiple distinct message IDs for one outbox row are competing
-- observations and surface in reconciliation.
CREATE TABLE IF NOT EXISTS provider_observations (
  outbox_id           TEXT NOT NULL,
  receipt_id          TEXT NOT NULL,
  provider_message_id TEXT,
  observed_by         TEXT NOT NULL,
  observed_epoch      INTEGER,
  observed_at         TEXT NOT NULL,
  PRIMARY KEY (outbox_id, provider_message_id)
);
CREATE INDEX IF NOT EXISTS provider_observations_outbox_idx ON provider_observations (outbox_id);
