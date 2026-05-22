CREATE TABLE outbox (
  id                  UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  
  tool_invocation_id  UUID          NOT NULL REFERENCES tool_invocations(id),
  step_run_id         UUID          NOT NULL REFERENCES step_runs(id),
  workflow_run_id     UUID          NOT NULL REFERENCES workflow_runs(id),
  
  message_type        TEXT          NOT NULL,
  message_payload     JSONB         NOT NULL,
  
  status              TEXT          NOT NULL DEFAULT 'pending'
      CHECK (status IN ('pending', 'published', 'delivered', 'failed', 'dead_lettered')),
  
  created_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
  published_at        TIMESTAMPTZ,
  delivered_at        TIMESTAMPTZ,
  delivery_attempts   INTEGER       NOT NULL DEFAULT 0,
  last_error          TEXT,
  
  external_idempotency_key TEXT     NOT NULL,
  
  sequence_num        INTEGER       NOT NULL,
  tenant_id           UUID          NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001',
  
  CONSTRAINT unique_outbox_step_sequence UNIQUE (step_run_id, sequence_num)
);

-- Resolve outbox foreign key
ALTER TABLE tool_invocations 
  ADD CONSTRAINT fk_tool_invocations_outbox 
  FOREIGN KEY (outbox_id) REFERENCES outbox(id);
