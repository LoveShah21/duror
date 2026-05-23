import os
from contextlib import contextmanager
from typing import Dict, Any, Generator, Optional
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.trace import Span, SpanKind

# Initialize OpenTelemetry Tracer
provider = TracerProvider(
    resource=Resource.create({
        "service.name": os.getenv("OTEL_SERVICE_NAME", "duror-worker"),
        "service.namespace": "duror",
        "service.version": "1.0.0",
        "telemetry.sdk.language": "py",
    })
)

otlp_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
if otlp_endpoint:
    try:
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
        processor = SimpleSpanProcessor(exporter)
        provider.add_span_processor(processor)
    except Exception as e:
        print(f"Failed to initialize OTLP gRPC exporter: {e}. Falling back to console/none exporter.")
        # Fallback to no-op or simple logging if packages fail to load
        pass

trace.set_tracer_provider(provider)
tracer = trace.get_tracer("duror-worker")

def extract_context(carrier: Dict[str, str]) -> Any:
    """Extract context from a map (like HTTP headers or workflow/step triggers)."""
    return TraceContextTextMapPropagator().extract(carrier)

def inject_context(carrier: Dict[str, str], context: Optional[Any] = None) -> None:
    """Inject context into a map for propagation."""
    TraceContextTextMapPropagator().inject(carrier, context)

@contextmanager
def trace_step_run(
    workflow_run_id: str,
    step_run_id: str,
    step_name: str,
    step_type: str,
    step_index: int,
    attempt: int,
    tenant_id: str,
    parent_carrier: Optional[Dict[str, str]] = None
) -> Generator[Span, None, None]:
    """
    Context manager for a step run span.
    """
    parent_ctx = extract_context(parent_carrier) if parent_carrier else None
    span_name = f"step_run:{step_name}"
    
    with tracer.start_as_current_span(
        name=span_name,
        context=parent_ctx,
        kind=SpanKind.INTERNAL
    ) as span:
        # Populate initial attributes
        span.set_attribute("workflow.id", workflow_run_id)
        span.set_attribute("workflow.step_index", step_index)
        span.set_attribute("workflow.step_name", step_name)
        span.set_attribute("workflow.step_type", step_type)
        span.set_attribute("workflow.tenant_id", tenant_id)
        span.set_attribute("step.id", step_run_id)
        span.set_attribute("step.attempt", attempt)
        span.set_attribute("step.status", "running")
        
        try:
            yield span
            span.set_attribute("step.status", "completed")
        except Exception as e:
            span.set_attribute("step.status", "failed")
            span.record_exception(e)
            span.set_status(trace.StatusCode.ERROR, str(e))
            raise

@contextmanager
def trace_llm_call(
    provider_name: str,
    model: str,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    top_p: Optional[float] = None
) -> Generator[Span, None, None]:
    """
    Context manager for LLM calls following GenAI semantic conventions.
    """
    with tracer.start_as_current_span(
        name=f"llm_call",
        kind=SpanKind.CLIENT
    ) as span:
        span.set_attribute("gen_ai.system", provider_name)
        span.set_attribute("gen_ai.request.model", model)
        span.set_attribute("gen_ai.operation.name", "chat")
        span.set_attribute("gen_ai.request.mode", "chat")
        
        if temperature is not None:
            span.set_attribute("gen_ai.request.temperature", temperature)
        if max_tokens is not None:
            span.set_attribute("gen_ai.request.max_tokens", max_tokens)
        if top_p is not None:
            span.set_attribute("gen_ai.request.top_p", top_p)
            
        yield span

@contextmanager
def trace_tool_call(
    tool_name: str,
    net_peer_name: Optional[str] = None,
    http_method: Optional[str] = None,
    http_url: Optional[str] = None,
    classification: Optional[str] = None,
    cache_hit: bool = False
) -> Generator[Span, None, None]:
    """
    Context manager for tool calls.
    """
    span_name = f"tool_call:{tool_name}"
    span_kind = SpanKind.CLIENT if http_url else SpanKind.INTERNAL
    
    import time
    start_time = time.time()
    
    with tracer.start_as_current_span(
        name=span_name,
        kind=span_kind
    ) as span:
        span.set_attribute("tool.name", tool_name)
        if classification:
            span.set_attribute("tool.classification", classification)
        span.set_attribute("tool.cache_hit", cache_hit)
        
        span.set_attribute("service.name", "http-client" if http_url else "duror-tool")
        span.set_attribute("service.namespace", "duror")
        
        if net_peer_name:
            span.set_attribute("net.peer.name", net_peer_name)
        if http_method:
            span.set_attribute("http.method", http_method)
        if http_url:
            span.set_attribute("http.url", http_url)
            span.set_attribute("http.scheme", http_url.split("://")[0] if "://" in http_url else "http")
            
        try:
            yield span
        except Exception as e:
            span.record_exception(e)
            span.set_status(trace.StatusCode.ERROR, f"Tool {tool_name} failed: {str(e)}")
            raise
        finally:
            duration_ms = int((time.time() - start_time) * 1000)
            span.set_attribute("tool.duration_ms", duration_ms)

@contextmanager
def trace_eval_span(
    eval_run_id: str,
    suite_name: str,
    suite_version: str
) -> Generator[Span, None, None]:
    """
    Context manager for evaluation spans.
    """
    with tracer.start_as_current_span(
        name="eval_span",
        kind=SpanKind.INTERNAL
    ) as span:
        span.set_attribute("service.name", "duror-eval")
        span.set_attribute("service.namespace", "duror")
        span.set_attribute("eval.id", eval_run_id)
        span.set_attribute("eval.suite_name", suite_name)
        span.set_attribute("eval.suite_version", suite_version)
        
        yield span
