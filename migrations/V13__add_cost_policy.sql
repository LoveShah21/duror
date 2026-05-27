ALTER TABLE workflow_runs
  ADD COLUMN cost_ceiling_usd   REAL,
  ADD COLUMN cost_warn_at_pct   REAL DEFAULT 0.8,
  ADD COLUMN cost_warn_emitted  BOOLEAN DEFAULT FALSE,
  ADD COLUMN cost_exceed_action TEXT DEFAULT 'hard_fail';
