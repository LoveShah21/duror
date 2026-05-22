import { NodeSDK } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-grpc';
import { SimpleSpanProcessor, BatchSpanProcessor } from '@opentelemetry/sdk-trace-node';
import { Resource } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME, ATTR_SERVICE_NAMESPACE } from '@opentelemetry/semantic-conventions';
import { trace, Tracer, Span, SpanContext, SpanKind, Context, propagation, context } from '@opentelemetry/api';
import * as dotenv from 'dotenv';

dotenv.config();

const otelEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://localhost:4317';
const serviceName = process.env.OTEL_SERVICE_NAME || 'duror-orchestrator';

let sdk: NodeSDK | null = null;

if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT) {
  const traceExporter = new OTLPTraceExporter({
    url: otelEndpoint,
  });

  sdk = new NodeSDK({
    resource: new Resource({
      [ATTR_SERVICE_NAME]: serviceName,
      [ATTR_SERVICE_NAMESPACE]: 'duror',
    }),
    spanProcessors: [new BatchSpanProcessor(traceExporter) as any],
  });

  sdk.start();
  console.log(`OpenTelemetry SDK initialized. Exporting traces to ${otelEndpoint}`);
} else {
  console.log('OpenTelemetry endpoint not configured. Traces will not be exported.');
}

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
      'workflow.id': workflowRunId,
      'workflow.name': workflowName,
      'workflow.version': workflowVersion,
      'workflow.tenant_id': tenantId,
      'workflow.status': 'running',
    },
  };

  if (parentContext) {
    const ctx = trace.setSpanContext(context.active(), parentContext);
    return tracer.startSpan(`workflow_run:${workflowName}`, spanOptions, ctx);
  }

  return tracer.startSpan(`workflow_run:${workflowName}`, spanOptions);
}
