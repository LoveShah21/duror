import { Counter, Histogram, register } from 'prom-client';

export const workflowRunsCounter = new Counter({
  name: 'duror_workflow_runs_total',
  help: 'Total workflow runs partitioned by outcome',
  labelNames: ['workflow_name', 'workflow_version', 'tenant_id', 'outcome'],
});

export const workflowDurationHistogram = new Histogram({
  name: 'duror_workflow_duration_seconds',
  help: 'Duration of workflow runs in seconds',
  labelNames: ['workflow_name', 'workflow_version', 'tenant_id', 'outcome'],
  buckets: [1, 5, 10, 30, 60, 120, 300, 600, 1800, 3600],
});

export { register };
