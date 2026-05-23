-- Alter workflow_runs to allow paused and rolled_back status
ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_status_check;

ALTER TABLE workflow_runs ADD CONSTRAINT workflow_runs_status_check 
  CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled', 'paused', 'rolled_back'));

-- Add failure and pause timestamp/reason columns
ALTER TABLE workflow_runs ADD COLUMN failed_at TIMESTAMPTZ;
ALTER TABLE workflow_runs ADD COLUMN failure_reason TEXT;
ALTER TABLE workflow_runs ADD COLUMN paused_at TIMESTAMPTZ;

-- Create human_tasks table
CREATE TABLE human_tasks (
  id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_run_id   UUID        NOT NULL REFERENCES workflow_runs(id),
  step_run_id       UUID        REFERENCES step_runs(id),
  task_type         TEXT        NOT NULL,
  status            TEXT        NOT NULL DEFAULT 'open'
                    CHECK (status IN ('open', 'resolved', 'expired')),
  context           JSONB       NOT NULL DEFAULT '{}',
  resolution        JSONB,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  resolved_at       TIMESTAMPTZ,
  expires_at        TIMESTAMPTZ,
  resolved_by       TEXT,
  tenant_id         UUID        NOT NULL DEFAULT 
                    '00000000-0000-0000-0000-000000000001'
);
