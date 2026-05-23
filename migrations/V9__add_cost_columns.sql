ALTER TABLE step_runs ADD COLUMN input_tokens INTEGER;
ALTER TABLE step_runs ADD COLUMN output_tokens INTEGER;
ALTER TABLE step_runs ADD COLUMN cost_usd REAL;
