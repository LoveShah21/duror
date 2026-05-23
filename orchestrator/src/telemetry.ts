import { NodeSDK } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { SimpleSpanProcessor } from '@opentelemetry/sdk-trace-node';
import { Resource } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME, ATTR_SERVICE_NAMESPACE } from '@opentelemetry/semantic-conventions';
import { trace, Tracer, Span, SpanContext, SpanKind, Context, propagation, context } from '@opentelemetry/api';
import * as dotenv from 'dotenv';

dotenv.config();

const otelEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://localhost:4317';
const serviceName = process.env.OTEL_SERVICE_NAME || 'duror-orchestrator';

const traceExporter = new OTLPTraceExporter({
  url: otelEndpoint,
});

const sdk = new NodeSDK({
  resource: new Resource({
    [ATTR_SERVICE_NAME]: serviceName,
    [ATTR_SERVICE_NAMESPACE]: 'duror',
  }),
  spanProcessors: [new SimpleSpanProcessor(traceExporter) as any],
});

sdk.start();
console.log(`OpenTelemetry SDK initialized. Exporting traces to ${otelEndpoint}`);

export const tracer: Tracer = trace.getTracer('duror-orchestrator', '1.0.0');

/**
 * Serializes a span context into a string (traceparent)
 */
export function serializeSpanContext(span: Span): string | null {
  const context = span.spanContext();
  if (!context) return null;
  // traceparent format: 00-traceid-spanid-traceflags
  const traceFlags = context.traceFlags.toString(16).padStart(2, '0');
  return `00-${context.traceId}-${context.spanId}-${traceFlags}`;
}

/**
 * Parses a traceparent string into a SpanContext
 */
export function parseTraceparent(traceparent: string): SpanContext | null {
  const parts = traceparent.split('-');
  if (parts.length < 4) return null;
  return {
    traceId: parts[1],
    spanId: parts[2],
    traceFlags: parseInt(parts[3], 16),
    isRemote: true,
  };
}

/**
 * Starts a workflow run span.
 */
export function startWorkflowSpan(
  workflowName: string,
  workflowVersion: string,
  workflowRunId: string,
  tenantId: string,
  parentTraceparent?: string
): Span {
  const parentContext = parentTraceparent ? parseTraceparent(parentTraceparent) : undefined;
  
  const spanOptions = {
    kind: SpanKind.INTERNAL,
    attributes: {
      'service.name': 'duror-orchestrator',
      'service.namespace': 'duror',
      'service.version': '1.0.0',
      'workflow.id': workflowRunId,
      'workflow.name': workflowName,
      'workflow.version': workflowVersion,
      'workflow.tenant_id': tenantId,
      'workflow.status': 'running',
    },
  };

  let span: Span;
  if (parentContext) {
    const ctx = trace.setSpanContext(context.active(), parentContext);
    span = tracer.startSpan(`workflow_run:${workflowName}`, spanOptions, ctx);
  } else {
    span = tracer.startSpan(`workflow_run:${workflowName}`, spanOptions);
  }

  if (workflowRunId && workflowRunId !== 'temp-id') {
    activeWorkflowSpans.set(workflowRunId, span);
  }
  return span;
}

export const activeWorkflowSpans = new Map<string, Span>();

export function updateWorkflowSpanStatus(workflowRunId: string, status: string): void {
  const span = activeWorkflowSpans.get(workflowRunId);
  if (span) {
    span.setAttribute('workflow.status', status);
  }
}

export async function closeWorkflowSpan(workflowRunId: string, status: string, client?: any): Promise<void> {
  console.log(`[TELEMETRY] closeWorkflowSpan called for workflowRunId=${workflowRunId}, status=${status}, hasActiveSpan=${activeWorkflowSpans.has(workflowRunId)}`);
  const span = activeWorkflowSpans.get(workflowRunId);
  if (!span) {
    console.log(`[TELEMETRY] No active span found in registry for workflowRunId=${workflowRunId}`);
    return;
  }

  try {
    const dbQuery = client ? client.query.bind(client) : require('./db/client').query;
    const statsRes = await dbQuery(
      `SELECT 
         COALESCE(SUM(input_tokens), 0)::integer as total_input_tokens,
         COALESCE(SUM(output_tokens), 0)::integer as total_output_tokens,
         COALESCE(SUM(cost_usd), 0.0)::double precision as total_cost_usd,
         COUNT(id)::integer as total_steps,
         COUNT(CASE WHEN status = 'failed' THEN 1 END)::integer as failed_steps
       FROM step_runs WHERE workflow_run_id = $1`,
      [workflowRunId]
    );

    const timeRes = await dbQuery(
      `SELECT created_at, updated_at, failed_at FROM workflow_runs WHERE id = $1`,
      [workflowRunId]
    );

    if (statsRes.rows.length > 0 && timeRes.rows.length > 0) {
      const stats = statsRes.rows[0];
      const run = timeRes.rows[0];

      const start = new Date(run.created_at).getTime();
      const endTime = run.updated_at || run.failed_at || new Date();
      const end = new Date(endTime).getTime();
      const durationMs = end - start;

      span.setAttribute('workflow.total_input_tokens', stats.total_input_tokens);
      span.setAttribute('workflow.total_output_tokens', stats.total_output_tokens);
      span.setAttribute('workflow.total_cost_usd', stats.total_cost_usd);
      span.setAttribute('workflow.total_steps', stats.total_steps);
      span.setAttribute('workflow.failed_steps', stats.failed_steps);
      span.setAttribute('workflow.duration_ms', durationMs);
      span.setAttribute('workflow.status', status);

      // Save the summed cost to the workflow_runs table
      await dbQuery(
        `UPDATE workflow_runs SET total_cost_usd = $1 WHERE id = $2`,
        [stats.total_cost_usd, workflowRunId]
      );
    }
  } catch (err) {
    console.error('Error fetching workflow metrics for OTel span:', err);
  } finally {
    console.log(`[TELEMETRY] Ending span for workflowRunId=${workflowRunId}`);
    span.end();
    activeWorkflowSpans.delete(workflowRunId);
    console.log(`[TELEMETRY] Span closed and deleted from registry for workflowRunId=${workflowRunId}`);
  }
}

