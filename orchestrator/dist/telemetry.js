"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.activeWorkflowSpans = exports.tracer = void 0;
exports.serializeSpanContext = serializeSpanContext;
exports.parseTraceparent = parseTraceparent;
exports.startWorkflowSpan = startWorkflowSpan;
exports.updateWorkflowSpanStatus = updateWorkflowSpanStatus;
exports.closeWorkflowSpan = closeWorkflowSpan;
const sdk_node_1 = require("@opentelemetry/sdk-node");
const exporter_trace_otlp_grpc_1 = require("@opentelemetry/exporter-trace-otlp-grpc");
const sdk_trace_node_1 = require("@opentelemetry/sdk-trace-node");
const resources_1 = require("@opentelemetry/resources");
const semantic_conventions_1 = require("@opentelemetry/semantic-conventions");
const api_1 = require("@opentelemetry/api");
const dotenv = __importStar(require("dotenv"));
dotenv.config();
const otelEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT || 'http://localhost:4317';
const serviceName = process.env.OTEL_SERVICE_NAME || 'duror-orchestrator';
const traceExporter = new exporter_trace_otlp_grpc_1.OTLPTraceExporter({
    url: otelEndpoint,
});
const sdk = new sdk_node_1.NodeSDK({
    resource: new resources_1.Resource({
        [semantic_conventions_1.ATTR_SERVICE_NAME]: serviceName,
        [semantic_conventions_1.ATTR_SERVICE_NAMESPACE]: 'duror',
    }),
    spanProcessors: [new sdk_trace_node_1.SimpleSpanProcessor(traceExporter)],
});
sdk.start();
console.log(`OpenTelemetry SDK initialized. Exporting traces to ${otelEndpoint}`);
exports.tracer = api_1.trace.getTracer('duror-orchestrator', '1.0.0');
/**
 * Serializes a span context into a string (traceparent)
 */
function serializeSpanContext(span) {
    const context = span.spanContext();
    if (!context)
        return null;
    // traceparent format: 00-traceid-spanid-traceflags
    const traceFlags = context.traceFlags.toString(16).padStart(2, '0');
    return `00-${context.traceId}-${context.spanId}-${traceFlags}`;
}
/**
 * Parses a traceparent string into a SpanContext
 */
function parseTraceparent(traceparent) {
    const parts = traceparent.split('-');
    if (parts.length < 4)
        return null;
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
function startWorkflowSpan(workflowName, workflowVersion, workflowRunId, tenantId, parentTraceparent) {
    const parentContext = parentTraceparent ? parseTraceparent(parentTraceparent) : undefined;
    const spanOptions = {
        kind: api_1.SpanKind.INTERNAL,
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
    let span;
    if (parentContext) {
        const ctx = api_1.trace.setSpanContext(api_1.context.active(), parentContext);
        span = exports.tracer.startSpan(`workflow_run:${workflowName}`, spanOptions, ctx);
    }
    else {
        span = exports.tracer.startSpan(`workflow_run:${workflowName}`, spanOptions);
    }
    if (workflowRunId && workflowRunId !== 'temp-id') {
        exports.activeWorkflowSpans.set(workflowRunId, span);
    }
    return span;
}
exports.activeWorkflowSpans = new Map();
function updateWorkflowSpanStatus(workflowRunId, status) {
    const span = exports.activeWorkflowSpans.get(workflowRunId);
    if (span) {
        span.setAttribute('workflow.status', status);
    }
}
async function closeWorkflowSpan(workflowRunId, status, client) {
    console.log(`[TELEMETRY] closeWorkflowSpan called for workflowRunId=${workflowRunId}, status=${status}, hasActiveSpan=${exports.activeWorkflowSpans.has(workflowRunId)}`);
    const span = exports.activeWorkflowSpans.get(workflowRunId);
    if (!span) {
        console.log(`[TELEMETRY] No active span found in registry for workflowRunId=${workflowRunId}`);
        return;
    }
    try {
        const dbQuery = client ? client.query.bind(client) : require('./db/client').query;
        const statsRes = await dbQuery(`SELECT 
         COALESCE(SUM(input_tokens), 0)::integer as total_input_tokens,
         COALESCE(SUM(output_tokens), 0)::integer as total_output_tokens,
         COALESCE(SUM(cost_usd), 0.0)::double precision as total_cost_usd,
         COUNT(id)::integer as total_steps,
         COUNT(CASE WHEN status = 'failed' THEN 1 END)::integer as failed_steps
       FROM step_runs WHERE workflow_run_id = $1`, [workflowRunId]);
        const timeRes = await dbQuery(`SELECT created_at, updated_at, failed_at FROM workflow_runs WHERE id = $1`, [workflowRunId]);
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
            await dbQuery(`UPDATE workflow_runs SET total_cost_usd = $1 WHERE id = $2`, [stats.total_cost_usd, workflowRunId]);
        }
    }
    catch (err) {
        console.error('Error fetching workflow metrics for OTel span:', err);
    }
    finally {
        console.log(`[TELEMETRY] Ending span for workflowRunId=${workflowRunId}`);
        span.end();
        exports.activeWorkflowSpans.delete(workflowRunId);
        console.log(`[TELEMETRY] Span closed and deleted from registry for workflowRunId=${workflowRunId}`);
    }
}
