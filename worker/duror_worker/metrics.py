"""
Duror Prometheus Metrics
========================
Defines all Prometheus metrics for the Duror worker.
Metrics server starts on METRICS_PORT env var if set.
"""
import os
import logging

logger = logging.getLogger(__name__)

# Lazy import so prometheus_client is optional (won't break if not installed)
try:
    from prometheus_client import Counter, Histogram, start_http_server as _start_http_server
    _PROMETHEUS_AVAILABLE = True
except ImportError:
    _PROMETHEUS_AVAILABLE = False
    logger.warning("prometheus_client not installed. Metrics will not be exported.")

if _PROMETHEUS_AVAILABLE:
    # 1. duror_step_duration_seconds (histogram)
    STEP_DURATION = Histogram(
        'duror_step_duration_seconds',
        'Wall-clock duration of each step_run execution in seconds',
        ['workflow_name', 'step_name', 'step_type', 'tenant_id', 'outcome'],
        buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0]
    )

    # 2. duror_llm_call_duration_seconds (histogram)
    LLM_CALL_DURATION = Histogram(
        'duror_llm_call_duration_seconds',
        'LLM API call duration in seconds',
        ['workflow_name', 'step_name', 'model', 'provider', 'tenant_id'],
        buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0]
    )

    # 3. duror_workflow_input_tokens_total (counter)
    WORKFLOW_INPUT_TOKENS = Counter(
        'duror_workflow_input_tokens_total',
        'Total input token count across all LLM calls in a workflow',
        ['workflow_name', 'workflow_version', 'model', 'provider', 'tenant_id']
    )

    # 4. duror_workflow_output_tokens_total (counter)
    WORKFLOW_OUTPUT_TOKENS = Counter(
        'duror_workflow_output_tokens_total',
        'Total output token count across all LLM calls in a workflow',
        ['workflow_name', 'workflow_version', 'model', 'provider', 'tenant_id']
    )

    # 5. duror_workflow_token_cost_usd_total (counter)
    WORKFLOW_TOKEN_COST_USD = Counter(
        'duror_workflow_token_cost_usd_total',
        'Total estimated USD cost of token usage for a workflow',
        ['workflow_name', 'workflow_version', 'model', 'provider', 'tenant_id']
    )

    # 6. duror_outbox_dead_letters_total (counter)
    OUTBOX_DEAD_LETTERS = Counter(
        'duror_outbox_dead_letters_total',
        'Total outbox messages that exceeded max delivery attempts and were dead-lettered',
        ['workflow_name', 'tool_name', 'tenant_id']
    )

    # 7. duror_step_retries_total (counter)
    STEP_RETRIES = Counter(
        'duror_step_retries_total',
        'Total step execution retry attempts',
        ['workflow_name', 'step_name', 'step_type', 'error_type', 'tenant_id']
    )

    # 8. duror_eval_score (histogram)
    EVAL_SCORE = Histogram(
        'duror_eval_score',
        'Weighted eval score from EvalResult',
        ['workflow_name', 'step_name', 'eval_suite_name', 'tenant_id'],
        buckets=[0.0, 0.5, 0.6, 0.7, 0.75, 0.8, 0.85, 0.9, 0.95, 1.0]
    )

    # 9. duror_eval_judge_variance (histogram)
    EVAL_JUDGE_VARIANCE = Histogram(
        'duror_eval_judge_variance',
        'Variance of LLM judge scores across multiple runs',
        ['workflow_name', 'step_name', 'eval_suite_name', 'tenant_id'],
        buckets=[0.0, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5]
    )

    # 10. duror_eval_errors_total (counter)
    EVAL_ERRORS = Counter(
        'duror_eval_errors_total',
        'Total evaluation execution errors',
        ['workflow_name', 'step_name', 'error_type', 'tenant_id']
    )

    # 11. duror_prompt_cache_hits_total (counter)
    PROMPT_CACHE_HITS = Counter(
        'duror_prompt_cache_hits_total',
        'Total prompt cache hits',
        ['workflow_name', 'step_name', 'model', 'tenant_id']
    )

    # 12. duror_prompt_cache_misses_total (counter)
    PROMPT_CACHE_MISSES = Counter(
        'duror_prompt_cache_misses_total',
        'Total prompt cache misses',
        ['workflow_name', 'step_name', 'model', 'tenant_id']
    )

    # 13. duror_prompt_cache_cost_saved_usd_total (counter)
    PROMPT_CACHE_COST_SAVED = Counter(
        'duror_prompt_cache_cost_saved_usd_total',
        'Total estimated cost saved due to prompt cache hits',
        ['workflow_name', 'step_name', 'model', 'tenant_id']
    )
else:
    # No-op stubs so import always works
    class _NoOpMetric:
        def labels(self, **kwargs): return self
        def inc(self, *args, **kwargs): pass
        def observe(self, *args, **kwargs): pass
        def time(self):
            import contextlib
            return contextlib.nullcontext()

    STEP_DURATION = _NoOpMetric()
    LLM_CALL_DURATION = _NoOpMetric()
    WORKFLOW_INPUT_TOKENS = _NoOpMetric()
    WORKFLOW_OUTPUT_TOKENS = _NoOpMetric()
    WORKFLOW_TOKEN_COST_USD = _NoOpMetric()
    OUTBOX_DEAD_LETTERS = _NoOpMetric()
    STEP_RETRIES = _NoOpMetric()
    EVAL_SCORE = _NoOpMetric()
    EVAL_JUDGE_VARIANCE = _NoOpMetric()
    EVAL_ERRORS = _NoOpMetric()
    PROMPT_CACHE_HITS = _NoOpMetric()
    PROMPT_CACHE_MISSES = _NoOpMetric()
    PROMPT_CACHE_COST_SAVED = _NoOpMetric()

    # Pre-register dead letter counter to appear in metrics even if 0
    # Since _PROMETHEUS_AVAILABLE is false, we don't need real registration.

def start_metrics_server(port: int = 8000) -> None:
    """
    Start the Prometheus HTTP metrics endpoint.
    Only called if METRICS_PORT env var is set.
    """
    if not _PROMETHEUS_AVAILABLE:
        logger.warning("Cannot start metrics server: prometheus_client not installed.")
        return
    try:
        _start_http_server(port)
        logger.info(f"Prometheus metrics server started on port {port}")
    except Exception as e:
        logger.error(f"Failed to start metrics server on port {port}: {e}")

# Pre-register outbox metric if prometheus client is available
if _PROMETHEUS_AVAILABLE:
    try:
        # Pre-registering standard dummy labels so the metric appears in /metrics output even if value is 0
        OUTBOX_DEAD_LETTERS.labels(workflow_name="placeholder", tool_name="placeholder", tenant_id="00000000-0000-0000-0000-000000000001")
    except Exception:
        pass
