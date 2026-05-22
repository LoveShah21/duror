CREATE TYPE invocation_status AS ENUM (
  'pending',
  'invoked', 
  'completed',
  'failed',
  'outboxed',
  'delivered'
);

CREATE TABLE tool_invocations (
  id                    UUID            PRIMARY KEY DEFAULT gen_random_uuid(),
  step_run_id           UUID            NOT NULL REFERENCES step_runs(id),
  
  tool_idempotency_key  TEXT            NOT NULL,
  
  tool_name             TEXT            NOT NULL,
  tool_classification   TEXT            NOT NULL,
  
  input_params          JSONB           NOT NULL,
  output_payload        JSONB,
  error_message         TEXT,
  
  status                invocation_status NOT NULL DEFAULT 'pending',
  outbox_id             UUID, -- circular reference resolved in V5
  
  invoked_at            TIMESTAMPTZ,
  completed_at          TIMESTAMPTZ,
  
  retry_of_id           UUID            REFERENCES tool_invocations(id),
  retry_count           INTEGER         NOT NULL DEFAULT 0,
  
  tenant_id             UUID            NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001',
  created_at            TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
  
  CONSTRAINT unique_tool_idempotency_key UNIQUE (tool_idempotency_key)
);
