import { Tracer, Span, SpanContext } from '@opentelemetry/api';
export declare const tracer: Tracer;
/**
 * Serializes a span context into a string (traceparent)
 */
export declare function serializeSpanContext(span: Span): string | null;
/**
 * Parses a traceparent string into a SpanContext
 */
export declare function parseTraceparent(traceparent: string): SpanContext | null;
/**
 * Starts a workflow run span.
 */
export declare function startWorkflowSpan(workflowName: string, workflowVersion: string, workflowRunId: string, tenantId: string, parentTraceparent?: string): Span;
export declare const activeWorkflowSpans: Map<string, Span>;
export declare function updateWorkflowSpanStatus(workflowRunId: string, status: string): void;
export declare function closeWorkflowSpan(workflowRunId: string, status: string, client?: any): Promise<void>;
