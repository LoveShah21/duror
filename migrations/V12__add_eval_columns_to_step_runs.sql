ALTER TABLE step_runs
  ADD COLUMN eval_passed      BOOLEAN,
  ADD COLUMN eval_judge_model TEXT,
  ADD COLUMN eval_ran_at      TIMESTAMPTZ;
