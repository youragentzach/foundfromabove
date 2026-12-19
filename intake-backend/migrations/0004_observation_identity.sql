-- Per-send observation identity. provider_message_id is nullable, and
-- SQLite treats NULLs as distinct under the (outbox_id,
-- provider_message_id) primary key, so two records of the SAME
-- acceptance with an unknown ID were not deduplicated. obs_key is a
-- stable identity minted once per provider send invocation and shared
-- by every callback that records that send's outcome (the timeout
-- continuation and the normal branch), so duplicate records of one send
-- collapse on this unique index, while DISTINCT sends (a resend whose
-- predecessor also accepted, ID unknown) keep distinct keys and are
-- preserved as separate evidence, never silently merged.
ALTER TABLE provider_observations ADD COLUMN obs_key TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS provider_observations_obs_key_idx ON provider_observations (obs_key);
