CREATE INDEX idx_workflow_runs_tenant_id ON workflow_runs(tenant_id);
CREATE INDEX idx_step_runs_workflow_run_id ON step_runs(workflow_run_id);
CREATE INDEX idx_step_runs_tenant_id ON step_runs(tenant_id);
CREATE INDEX idx_step_runs_status ON step_runs(status);

CREATE INDEX idx_checkpoints_workflow_run ON checkpoints(workflow_run_id, sequence_num DESC);
CREATE INDEX idx_checkpoints_step_run ON checkpoints(step_run_id);
CREATE INDEX idx_checkpoints_tenant_id ON checkpoints(tenant_id);

CREATE INDEX idx_tool_invocations_step_run_id ON tool_invocations(step_run_id);
CREATE INDEX idx_tool_invocations_tenant_id ON tool_invocations(tenant_id);
CREATE INDEX idx_tool_invocations_idempotency ON tool_invocations(tool_idempotency_key);

CREATE INDEX idx_outbox_workflow_run_id ON outbox(workflow_run_id);
CREATE INDEX idx_outbox_step_run_id ON outbox(step_run_id);
CREATE INDEX idx_outbox_status_created_at ON outbox(status, created_at);
