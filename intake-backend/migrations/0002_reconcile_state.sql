-- Reconciliation checkpoint: the windowed scan persists its cursor here so
-- each scheduled run examines a bounded slice and coverage accumulates
-- across runs instead of re-scanning whole tables every time.
CREATE TABLE IF NOT EXISTS reconcile_state (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
