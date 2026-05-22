CREATE TYPE step_status AS ENUM (
  'pending',
  'in_progress', 
  'completed',
  'failed',
  'rolled_back',
  'cancelled'
);

CREATE TABLE step_runs (
  id                    UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_run_id       UUID          NOT NULL REFERENCES workflow_runs(id),
  step_name             TEXT          NOT NULL,
  step_type             TEXT          NOT NULL,
  step_index            INTEGER       NOT NULL,
  
  idempotency_key       TEXT          NOT NULL,
  
  status                step_status   NOT NULL DEFAULT 'pending',
  attempt               INTEGER       NOT NULL DEFAULT 1,
  created_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  claimed_at            TIMESTAMPTZ,
  started_at            TIMESTAMPTZ,
  completed_at          TIMESTAMPTZ,
  
  worker_id             TEXT,
  worker_instance_id    TEXT,
  
  input_payload        JSONB         NOT NULL,
  output_payload       JSONB,
  error_message        TEXT,
  error_type           TEXT,
  
  retry_policy         JSONB,
  last_retry_at        TIMESTAMPTZ,
  next_retry_at        TIMESTAMPTZ,
  retry_count          INTEGER       NOT NULL DEFAULT 0,
  
  checkpoint_id        UUID, -- circular reference resolved in V3
  last_checkpoint_at   TIMESTAMPTZ,
  
  version              INTEGER       NOT NULL DEFAULT 1,
  workflow_run_version INTEGER       NOT NULL DEFAULT 1,
  
  eval_score           REAL,
  eval_reasoning       TEXT,
  
  tenant_id             UUID          NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001',
  CONSTRAINT unique_idempotency_key UNIQUE (workflow_run_id, step_name, attempt)
);
