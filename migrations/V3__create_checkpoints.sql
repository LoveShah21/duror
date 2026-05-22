CREATE TABLE checkpoints (
  id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  workflow_run_id   UUID        NOT NULL REFERENCES workflow_runs(id),
  step_run_id       UUID        NOT NULL REFERENCES step_runs(id),
  
  memory_summary    TEXT        NOT NULL,
  memory_variables  JSONB       NOT NULL DEFAULT '{}',
  
  pending_tool_results JSONB    NOT NULL DEFAULT '{}',
  recent_messages   JSONB       NOT NULL DEFAULT '[]',
  
  pending_step_ids  UUID[]      NOT NULL DEFAULT '{}',
  next_step_name    TEXT        NOT NULL,
  
  checkpoint_reason TEXT        NOT NULL CHECK (checkpoint_reason IN ('boundary', 'manual', 'pre_retry', 'timeout_warning')),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  
  sequence_num      INTEGER      NOT NULL,
  tenant_id         UUID         NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001',
  
  CONSTRAINT unique_workflow_sequence UNIQUE (workflow_run_id, sequence_num)
);

-- Resolve circular references
ALTER TABLE step_runs 
  ADD CONSTRAINT fk_step_runs_checkpoint 
  FOREIGN KEY (checkpoint_id) REFERENCES checkpoints(id);

ALTER TABLE workflow_runs 
  ADD CONSTRAINT fk_workflow_runs_checkpoint 
  FOREIGN KEY (last_checkpoint_id) REFERENCES checkpoints(id);
