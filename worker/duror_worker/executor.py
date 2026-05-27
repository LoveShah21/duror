import os
import re
import time
import datetime
import logging
import threading
import psycopg2
import psycopg2.extras
import jmespath
import hashlib
import json
from typing import Dict, Any, Tuple, Optional, List
import redis

from duror_worker.idempotency import generate_idempotency_key
from duror_worker.checkpoint import save_atomic_checkpoint, get_last_checkpoint
from duror_worker.outbox import prepare_outbox, complete_outbox, fail_outbox
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.llm.client import LlmClient
from duror_worker.telemetry import trace_step_run, trace_eval_span, trace_tool_call

logger = logging.getLogger(__name__)

def render_template(template: str, context: Dict[str, Any]) -> str:
    """
    Renders double-curly braces {{ path }} by evaluating path as a JMESPath
    expression against the context.
    """
    def replacer(match):
        path = match.group(1).strip()
        val = jmespath.search(path, context)
        if val is None:
            return ""
        return str(val)
    return re.sub(r"\{\{([^}]+)\}\}", replacer, template)

def render_value(val: Any, context: Dict[str, Any]) -> Any:
    """
    Recursively renders templates in dictionary values or lists.
    """
    if isinstance(val, str):
        return render_template(val, context)
    elif isinstance(val, dict):
        return {k: render_value(v, context) for k, v in val.items()}
    elif isinstance(val, list):
        return [render_value(item, context) for item in val]
    return val

def clean_payload(obj: Any) -> Any:
    """
    Recursively removes OTel/tracing context keys and key names starting with '_'
    from the dictionary or list to prevent cache pollution.
    """
    if isinstance(obj, dict):
        return {k: clean_payload(v) for k, v in obj.items() if not k.startswith('_') and k != 'traceparent'}
    elif isinstance(obj, list):
        return [clean_payload(item) for item in obj]
    return obj

def compute_cache_key(workflow_version: str, step_name: str, input_payload: Dict[str, Any]) -> str:
    """
    Computes a SHA-256 prompt cache key based on workflow version, step name,
    and a sorted JSON representation of the cleaned input payload.
    """
    cleaned = clean_payload(input_payload)
    payload_str = json.dumps(cleaned, sort_keys=True)
    raw_key = f"{workflow_version}:{step_name}:{payload_str}"
    return hashlib.sha256(raw_key.encode('utf-8')).hexdigest()

def evaluate_expression(expression: str, context: Dict[str, Any]) -> bool:
    """
    Evaluates a JMESPath expression and asserts it returns a boolean.
    """
    # Enforce schema constraint: reject comparison to string 'true'/'false'
    if "=='true'" in expression.replace(" ", "") or "=='false'" in expression.replace(" ", ""):
        raise ValueError(
            f"JMESPath string comparison to 'true'/'false' detected in expression '{expression}'. "
            f"Must use boolean literal: `` `true` `` or `` `false` ``."
        )

    result = jmespath.search(expression, context)
    if not isinstance(result, bool):
        raise ValueError(
            f"Expression '{expression}' returned {type(result).__name__}: {result} — must be bool"
        )
    return result


def _is_retryable_error(error: Exception, retry_policy: dict) -> bool:
    """
    Returns True if the error is retryable according to the retry policy.
    Non-retryable errors take precedence over retryable ones.
    If neither list is defined, defaults to retryable=True.
    """
    error_type = type(error).__name__
    non_retryable = retry_policy.get("non_retryable_errors", [])
    retryable = retry_policy.get("retryable_errors", [])

    if error_type in non_retryable:
        return False
    if retryable and error_type not in retryable:
        return False  # explicit retryable list exists but this error isn't in it
    return True


class HeartbeatThread(threading.Thread):
    """
    Background heartbeat thread that extends Postgres claimed_at/heartbeat
    and BullMQ Redis locks every lockDuration/3.
    """
    def __init__(
        self,
        db_url: str,
        redis_url: Optional[str],
        step_run_id: str,
        worker_id: str,
        worker_instance_id: str,
        redis_lock_key: Optional[str] = None,
        interval_seconds: float = 10.0,
        lock_duration_ms: int = 30000,
        skip_heartbeat: bool = False
    ):
        super().__init__(daemon=True)
        self.db_url = db_url
        self.redis_url = redis_url
        self.step_run_id = step_run_id
        self.worker_id = worker_id
        self.worker_instance_id = worker_instance_id
        self.redis_lock_key = redis_lock_key
        self.interval_seconds = interval_seconds
        self.lock_duration_ms = lock_duration_ms
        self.skip_heartbeat = skip_heartbeat
        self.stop_event = threading.Event()

    def run(self):
        if self.skip_heartbeat:
            logger.info(f"Heartbeat updates skipped for step {self.step_run_id} (timeout simulation)")
            return

        r_client = None
        if self.redis_url and self.redis_lock_key:
            try:
                r_client = redis.from_url(self.redis_url)
            except Exception as e:
                logger.error(f"Heartbeat failed to connect to Redis: {e}")

        consecutive_failures = 0

        while not self.stop_event.wait(self.interval_seconds):
            try:
                # 1. Update Postgres step_runs claimed_at AND last_heartbeat_at
                try:
                    conn = psycopg2.connect(self.db_url)
                    try:
                        with conn:
                            with conn.cursor() as cur:
                                cur.execute("""
                                    UPDATE step_runs
                                    SET claimed_at = NOW(),
                                        last_heartbeat_at = NOW()
                                    WHERE id = %s AND worker_id = %s AND worker_instance_id = %s;
                                """, (self.step_run_id, self.worker_id, self.worker_instance_id))
                    finally:
                        conn.close()
                except Exception as e:
                    logger.error(f"Postgres heartbeat extension failed for {self.step_run_id}: {e}")
                    raise e

                # 2. Update Redis visibility timeout / BullMQ lock TTL
                if r_client and self.redis_lock_key:
                    try:
                        r_client.pexpire(self.redis_lock_key, self.lock_duration_ms)
                    except Exception as e:
                        logger.error(f"Redis lock extension failed for {self.redis_lock_key}: {e}")
                        raise e

                consecutive_failures = 0
            except Exception as loop_err:
                consecutive_failures += 1
                if consecutive_failures >= 5:
                    logger.critical(f"Heartbeat failed 5 times consecutively for {self.step_run_id}. Exiting heartbeat thread.")
                    break

    def stop(self):
        self.stop_event.set()


class WorkflowExecutor:
    def __init__(
        self,
        db_url: str,
        redis_url: Optional[str] = None,
        worker_id: str = "worker-1",
        worker_instance_id: Optional[str] = None,
        heartbeat_timeout_seconds: int = 30
    ):
        self.db_url = db_url
        self.redis_url = redis_url
        self.worker_id = worker_id
        self.worker_instance_id = worker_instance_id or f"instance-{os.getpid()}"
        self.heartbeat_timeout_seconds = heartbeat_timeout_seconds
        self.llm_client = LlmClient()

    def claim_step_run(self, conn, step_run_id: str) -> Tuple[str, Optional[Dict[str, Any]]]:
        """
        Implements the recovery protocol on worker claim:
        1. Check if step_run.status = 'completed' -> skip
        2. If status = 'in_progress' and checkpoint exists -> check worker heartbeat staleness
        3. If stale -> resume from checkpoint
        4. If not stale -> let original worker continue
        5. If status = 'pending' -> normal claim
        """
        with conn.cursor() as cur:
            cur.execute("""
                SELECT status, worker_id, worker_instance_id, claimed_at, workflow_run_id,
                       tenant_id, step_name, step_type, step_index, input_payload,
                       retry_count, retry_policy
                FROM step_runs
                WHERE id = %s
                FOR UPDATE;
            """, (step_run_id,))
            row = cur.fetchone()
            if not row:
                return "not_found", None

            status, db_worker_id, db_instance_id, claimed_at, workflow_run_id, tenant_id, step_name, step_type, step_index, input_payload, retry_count, retry_policy = row

            step_run_data = {
                "id": step_run_id,
                "status": status,
                "worker_id": db_worker_id,
                "worker_instance_id": db_instance_id,
                "claimed_at": claimed_at,
                "workflow_run_id": workflow_run_id,
                "tenant_id": tenant_id,
                "step_name": step_name,
                "step_type": step_type,
                "step_index": step_index,
                "input_payload": input_payload,
                "retry_count": retry_count,
                "retry_policy": retry_policy or {}
            }

            if status == "completed":
                return "completed", step_run_data

            if status == "in_progress":
                now = datetime.datetime.now(datetime.timezone.utc)
                is_stale = False
                if claimed_at:
                    is_stale = (now - claimed_at).total_seconds() > self.heartbeat_timeout_seconds
                else:
                    is_stale = True

                if is_stale:
                    cur.execute("""
                        UPDATE step_runs
                        SET worker_id = %s,
                            worker_instance_id = %s,
                            claimed_at = NOW(),
                            started_at = COALESCE(started_at, NOW())
                        WHERE id = %s;
                    """, (self.worker_id, self.worker_instance_id, step_run_id))
                    step_run_data["worker_id"] = self.worker_id
                    step_run_data["worker_instance_id"] = self.worker_instance_id
                    step_run_data["claimed_at"] = now
                    return "resumed", step_run_data
                else:
                    return "running", step_run_data

            if status == "pending":
                cur.execute("""
                    UPDATE step_runs
                    SET status = 'in_progress',
                        worker_id = %s,
                        worker_instance_id = %s,
                        claimed_at = NOW(),
                        started_at = NOW()
                    WHERE id = %s;
                """, (self.worker_id, self.worker_instance_id, step_run_id))
                step_run_data["status"] = "in_progress"
                step_run_data["worker_id"] = self.worker_id
                step_run_data["worker_instance_id"] = self.worker_instance_id
                step_run_data["claimed_at"] = datetime.datetime.now(datetime.timezone.utc)
                return "claimed", step_run_data

            return "invalid_status", step_run_data

    def compile_workflow_context(self, conn, workflow_run_id: str) -> Dict[str, Any]:
        """
        Builds the context representation of the workflow execution.
        """
        with conn.cursor() as cur:
            cur.execute("SELECT input_payload FROM workflow_runs WHERE id = %s;", (workflow_run_id,))
            wf_row = cur.fetchone()
            input_payload = wf_row[0] if wf_row else {}

            cur.execute("""
                SELECT step_name, output_payload, eval_score
                FROM step_runs
                WHERE workflow_run_id = %s AND status = 'completed'
                ORDER BY step_index ASC;
            """, (workflow_run_id,))
            step_rows = cur.fetchall()

            steps_ctx = {}
            for s_name, out_payload, eval_s in step_rows:
                steps_ctx[s_name] = {
                    "output": out_payload,
                    "eval_score": eval_s
                }

            return {
                "inputs": input_payload,
                "steps": steps_ctx,
                "variables": {}
            }

    def execute_llm_judge(self, criteria: str, task: str, input_json: Any, output_json: Any) -> Tuple[float, str]:
        """
        Runs an LLM judge on the output to assign correctness score and reasoning.
        """
        eval_run_id = f"eval_{int(time.time())}"
        with trace_eval_span(eval_run_id, "step_run_judge", "1.0.0") as span:
            prompt = f"""You are an expert evaluator assessing a step execution.

## Input
```json
{input_json}
```

## Agent Output
```json
{output_json}
```

## Task
{task}

## Criteria
{criteria}

Return ONLY valid JSON:
{{
  "score": <0.0-1.0>,
  "reasoning": "<1-3 sentences>"
}}
"""
            try:
                response = self.llm_client.chat_completion(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": prompt}],
                    temperature=0.0
                )
                import json
                result = json.loads(response["content"])
                score = float(result.get("score", 0.0))
                reasoning = result.get("reasoning", "No reasoning provided.")
                
                span.set_attribute("eval.total_score", score)
                span.set_attribute("eval.passed", score >= 0.8)
                span.set_attribute("eval.judge_model", "gpt-4o-mini-2024-07-18")
                span.set_attribute("eval.scorer.llm_judge.score", score)
                
                return score, reasoning
            except Exception as e:
                logger.error(f"LLM judge failed: {e}")
                return 0.0, f"Judge error: {str(e)}"

    def handle_step_failure(self, conn, step_run_id: str, error: Exception, step_run_data: Dict[str, Any]) -> bool:
        """
        Applies retry policies. Returns True if retryable, False if HARD_FAIL.
        Always sets status='failed' locally; orchestrator creates retry rows.
        """
        retry_policy = step_run_data.get("retry_policy") or {}
        retry_count = step_run_data.get("retry_count", 0)
        max_attempts = retry_policy.get("max_attempts", 3)

        can_retry = False
        if _is_retryable_error(error, retry_policy):
            if retry_count + 1 < max_attempts:
                can_retry = True

        with conn.cursor() as cur:
            cur.execute("""
                UPDATE step_runs
                SET status = 'failed',
                    error_message = %s,
                    error_type = %s,
                    completed_at = NOW()
                WHERE id = %s;
            """, (str(error), type(error).__name__, step_run_id))

            if not can_retry:
                cur.execute("""
                    UPDATE workflow_runs
                    SET status = 'failed',
                        error_message = %s,
                        updated_at = NOW()
                    WHERE id = %s;
                """, (
                    f"Step {step_run_data.get('step_name')} failed: {str(error)}",
                    step_run_data.get("workflow_run_id")
                ))

        return can_retry

    def run_step_run(
        self,
        step_run_id: str,
        queue_name: Optional[str] = None,
        job_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Execute a claimed step run to completion.
        """
        conn = psycopg2.connect(self.db_url)
        try:
            conn.autocommit = False
            
            # Claim the step run
            claim_status, step_data = self.claim_step_run(conn, step_run_id)
            if claim_status in ("completed", "running", "not_found", "invalid_status"):
                conn.commit()
                return {"status": claim_status}

            conn.commit()  # Claim is durable now
            
            workflow_run_id = step_data["workflow_run_id"]
            step_name = step_data["step_name"]
            step_type = step_data["step_type"]
            step_index = step_data["step_index"]
            attempt = step_data["retry_count"] + 1
            tenant_id = step_data["tenant_id"]
            input_payload = step_data["input_payload"]

            # Fetch workflow_name and workflow_version from workflow_runs table
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT workflow_name, workflow_version FROM workflow_runs WHERE id = %s;",
                    (workflow_run_id,)
                )
                wf_row = cur.fetchone()
                workflow_name = wf_row[0] if wf_row else "unknown"
                workflow_version = wf_row[1] if wf_row else "1.0.0"

            # Trace Context Propagation extraction
            traceparent = None
            if input_payload and isinstance(input_payload, dict):
                traceparent = input_payload.get("traceparent")
                if not traceparent:
                    traceparent = input_payload.get("_otel_context", {}).get("traceparent")
                if not traceparent:
                    traceparent = input_payload.get("inputs", {}).get("_otel_context", {}).get("traceparent")

            if not traceparent:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT input_payload FROM workflow_runs WHERE id = %s;", (workflow_run_id,))
                        wf_row_ctx = cur.fetchone()
                        if wf_row_ctx and wf_row_ctx[0] and isinstance(wf_row_ctx[0], dict):
                            traceparent = wf_row_ctx[0].get("_otel_context", {}).get("traceparent")
                except Exception as e:
                    logger.warning(f"Failed to fetch workflow_run OTel context: {e}")

            parent_carrier = {"traceparent": traceparent} if traceparent else None
            step_start_time = time.time()

            # Initialize heartbeat lock key if Redis is available
            redis_lock_key = f"bull:{queue_name}:{job_id}:lock" if queue_name and job_id else None
            
            # Start background heartbeat thread
            arguments = input_payload.get("arguments", {}) or {}
            skip_heartbeat = arguments.get("simulate_timeout") is True
            heartbeat = HeartbeatThread(
                db_url=self.db_url,
                redis_url=self.redis_url,
                step_run_id=step_run_id,
                worker_id=self.worker_id,
                worker_instance_id=self.worker_instance_id,
                redis_lock_key=redis_lock_key,
                skip_heartbeat=skip_heartbeat
            )
            heartbeat.start()

            # Initialize step OTel/metrics token and cost fields
            input_tokens = 0
            output_tokens = 0
            cost_usd = 0.0

            try:
                # 1. Open OTel step trace span with the parent context carrier
                with trace_step_run(
                    workflow_run_id=workflow_run_id,
                    step_run_id=step_run_id,
                    step_name=step_name,
                    step_type=step_type,
                    step_index=step_index,
                    attempt=attempt,
                    tenant_id=tenant_id,
                    parent_carrier=parent_carrier
                ) as step_span:
                    
                    # 2. Get last checkpoint if resuming
                    checkpoint = get_last_checkpoint(conn, workflow_run_id)
                    
                    # 3. Build context
                    context = self.compile_workflow_context(conn, workflow_run_id)
                    if checkpoint:
                        context["variables"] = checkpoint.get("memory_variables", {})

                    # Execute the step based on type
                    step_output = {}
                    if step_type == "llm_step":
                        model = input_payload.get("model", "gpt-4o-mini")
                        prompt_template = input_payload.get("prompt", "")
                        temperature = input_payload.get("temperature", 0.7)
                        
                        # 1. Compute cache key
                        cache_key = compute_cache_key(workflow_version, step_name, input_payload)
                        
                        # 2. Check cache
                        cached_row = None
                        with conn.cursor() as cur:
                            cur.execute(
                                "SELECT id, model, input_tokens, output_tokens, response, cost_usd FROM prompt_cache WHERE cache_key = %s AND expires_at > NOW();",
                                (cache_key,)
                            )
                            cached_row = cur.fetchone()
                            
                        if cached_row:
                            cached_id, cached_model, cached_in_tokens, cached_out_tokens, cached_resp, cached_cost = cached_row
                            
                            # Increment hit count in DB
                            with conn.cursor() as cur:
                                cur.execute(
                                    "UPDATE prompt_cache SET hit_count = hit_count + 1 WHERE id = %s;",
                                    (cached_id,)
                                )
                            
                            # Record Prometheus Metrics for hit
                            from duror_worker.metrics import PROMPT_CACHE_HITS, PROMPT_CACHE_COST_SAVED
                            try:
                                PROMPT_CACHE_HITS.labels(
                                    workflow_name=workflow_name,
                                    step_name=step_name,
                                    model=cached_model,
                                    tenant_id=tenant_id
                                ).inc()
                                
                                PROMPT_CACHE_COST_SAVED.labels(
                                    workflow_name=workflow_name,
                                    step_name=step_name,
                                    model=cached_model,
                                    tenant_id=tenant_id
                                ).inc(cached_cost)
                            except Exception as met_err:
                                logger.warning(f"Failed to record cache hit metrics: {met_err}")
                                
                            # Set OTel span attribute
                            step_span.set_attribute("llm.cache_hit", True)
                            step_span.set_attribute("step.input_tokens", cached_in_tokens)
                            step_span.set_attribute("step.output_tokens", cached_out_tokens)
                            step_span.set_attribute("step.total_tokens", cached_in_tokens + cached_out_tokens)
                            step_span.set_attribute("step.cost_usd", 0.0)

                            input_tokens = cached_in_tokens
                            output_tokens = cached_out_tokens
                            cost_usd = 0.0
                            
                            step_output = {
                                "response": cached_resp["content"] if "content" in cached_resp else cached_resp.get("response", ""),
                                "cost_usd": 0.0,
                                "usage": {
                                    "input_tokens": cached_in_tokens,
                                    "output_tokens": cached_out_tokens
                                }
                            }
                            logger.info(f"LLM Step {step_name} hit prompt cache. Reused cached response.")
                        else:
                            # Cache miss: render prompt and execute call
                            rendered_prompt = render_template(prompt_template, context)
                            messages = [{"role": "user", "content": rendered_prompt}]
                            llm_start = time.time()
                            llm_result = self.llm_client.chat_completion(
                                model=model,
                                messages=messages,
                                temperature=temperature
                            )
                            llm_duration = time.time() - llm_start
                            
                            input_tokens = llm_result["input_tokens"]
                            output_tokens = llm_result["output_tokens"]
                            cost_usd = llm_result["cost_usd"]
                            response_model = llm_result["model"]
                            inferred_provider = llm_result["provider"]

                            # Record Prometheus Metrics for cache miss
                            from duror_worker.metrics import PROMPT_CACHE_MISSES
                            try:
                                PROMPT_CACHE_MISSES.labels(
                                    workflow_name=workflow_name,
                                    step_name=step_name,
                                    model=response_model,
                                    tenant_id=tenant_id
                                ).inc()
                            except Exception as met_err:
                                logger.warning(f"Failed to record cache miss metric: {met_err}")
                                
                            # Record Prometheus metrics for LLM usage
                            from duror_worker.metrics import (
                                WORKFLOW_INPUT_TOKENS,
                                WORKFLOW_OUTPUT_TOKENS,
                                WORKFLOW_TOKEN_COST_USD,
                                LLM_CALL_DURATION
                            )
                            try:
                                LLM_CALL_DURATION.labels(
                                    workflow_name=workflow_name,
                                    step_name=step_name,
                                    model=response_model,
                                    provider=inferred_provider,
                                    tenant_id=tenant_id
                                ).observe(llm_duration)

                                WORKFLOW_INPUT_TOKENS.labels(
                                    workflow_name=workflow_name,
                                    workflow_version=workflow_version,
                                    model=response_model,
                                    provider=inferred_provider,
                                    tenant_id=tenant_id
                                ).inc(input_tokens)

                                WORKFLOW_OUTPUT_TOKENS.labels(
                                    workflow_name=workflow_name,
                                    workflow_version=workflow_version,
                                    model=response_model,
                                    provider=inferred_provider,
                                    tenant_id=tenant_id
                                ).inc(output_tokens)

                                WORKFLOW_TOKEN_COST_USD.labels(
                                    workflow_name=workflow_name,
                                    workflow_version=workflow_version,
                                    model=response_model,
                                    provider=inferred_provider,
                                    tenant_id=tenant_id
                                ).inc(cost_usd)
                            except Exception as met_err:
                                logger.warning(f"Failed to record LLM metrics: {met_err}")

                            # Write result to cache
                            try:
                                with conn.cursor() as cur:
                                    cur.execute(
                                        """INSERT INTO prompt_cache 
                                           (cache_key, model, input_tokens, output_tokens, response, cost_usd, tenant_id)
                                           VALUES (%s, %s, %s, %s, %s, %s, %s)
                                           ON CONFLICT (cache_key) DO UPDATE 
                                           SET hit_count = prompt_cache.hit_count + 1;""",
                                        (
                                            cache_key,
                                            response_model,
                                            input_tokens,
                                            output_tokens,
                                            psycopg2.extras.Json(llm_result),
                                            cost_usd,
                                            tenant_id
                                        )
                                    )
                            except Exception as db_cache_err:
                                logger.warning(f"Failed to insert LLM response into prompt_cache: {db_cache_err}")

                            step_span.set_attribute("llm.cache_hit", False)
                            step_span.set_attribute("step.input_tokens", input_tokens)
                            step_span.set_attribute("step.output_tokens", output_tokens)
                            step_span.set_attribute("step.total_tokens", llm_result["total_tokens"])
                            step_span.set_attribute("step.cost_usd", cost_usd)

                            step_output = {
                                "response": llm_result["content"],
                                "cost_usd": cost_usd,
                                "usage": {
                                    "input_tokens": input_tokens,
                                    "output_tokens": output_tokens
                                }
                            }

                    elif step_type == "tool_step":
                        tool_identifier = input_payload.get("tool_identifier")
                        tool_args = input_payload.get("arguments", {})
                        
                        # Render tool args using context
                        rendered_args = render_value(tool_args, context)
                        
                        # Resolve classification
                        override_class = input_payload.get("classification")
                        classification = tool_registry.resolve_classification(tool_identifier, override_class)
                        
                        tool_key = f"{workflow_run_id}:{step_run_id}:{tool_identifier}:1"
                        
                        from duror_worker.telemetry import trace_tool_call
                        
                        # Check checkpoint cache for read-only tools
                        cached_result = None
                        if checkpoint and classification in (ToolClassification.DETERMINISTIC_READ, ToolClassification.NONDETERMINISTIC_READ):
                            cached_result = checkpoint.get("pending_tool_results", {}).get(tool_key)
                        
                        # If cached deterministic or we are resuming a non-deterministic read
                        if cached_result and (classification == ToolClassification.DETERMINISTIC_READ or claim_status == "resumed"):
                            with trace_tool_call(
                                tool_name=tool_identifier,
                                classification=classification.value if hasattr(classification, "value") else str(classification),
                                cache_hit=True
                            ) as tool_span:
                                tool_result = cached_result
                                logger.info(f"Tool {tool_identifier} short-circuited using cached result")
                        else:
                            # HTTP URLs check for CLIENT kind tracing
                            http_url = rendered_args.get("url") if tool_identifier in ("http_post", "http_get") else None
                            http_method = rendered_args.get("method", "GET") if http_url else None
                            
                            with trace_tool_call(
                                tool_name=tool_identifier,
                                classification=classification.value if hasattr(classification, "value") else str(classification),
                                http_url=http_url,
                                http_method=http_method,
                                cache_hit=False
                            ) as tool_span:
                                # If side-effecting, apply Outbox Pattern
                                if classification == ToolClassification.SIDE_EFFECTING:
                                    ext_key = f"ext:{workflow_run_id}:{step_run_id}:{tool_identifier}:1"
                                    
                                    # Query existing tool invocation status
                                    with conn.cursor() as cur:
                                        cur.execute("""
                                            SELECT status, output_payload FROM tool_invocations
                                            WHERE tool_idempotency_key = %s;
                                        """, (ext_key,))
                                        ti_row = cur.fetchone()

                                    if ti_row and ti_row[0] == 'completed':
                                        tool_result = ti_row[1]
                                        logger.info(f"Side-effecting tool {tool_identifier} already completed in previous attempt. Reusing cached result.")
                                    else:
                                        outbox_id, invocation_id, ext_key = prepare_outbox(
                                            conn, step_run_id, workflow_run_id, tool_identifier, classification, rendered_args, 1, tenant_id
                                        )
                                        conn.commit() # Outbox row committed BEFORE external API call
                                        
                                        # Add the idempotency key to headers for HTTP calls
                                        if tool_identifier in ("http_post", "http_get"):
                                            headers = rendered_args.get("headers", {}) or {}
                                            headers["X-Idempotency-Key"] = ext_key
                                            rendered_args["headers"] = headers
                                        
                                        try:
                                            tool_result = tool_registry.execute(tool_identifier, **rendered_args)
                                            if isinstance(tool_result, dict) and "error" in tool_result:
                                                raise Exception(tool_result["error"])
                                                
                                            complete_outbox(conn, outbox_id, invocation_id, tool_result)
                                            conn.commit()
                                        except Exception as tool_err:
                                            fail_outbox(conn, outbox_id, invocation_id, str(tool_err))
                                            conn.commit()
                                            raise tool_err
                                else:
                                    # Normal execution for non-side-effecting read tools
                                    tool_result = tool_registry.execute(tool_identifier, **rendered_args)
                                    if isinstance(tool_result, dict) and "error" in tool_result:
                                        raise Exception(tool_result["error"])
                                        
                                # Set HTTP status code if present in response
                                if isinstance(tool_result, dict):
                                    status_code = tool_result.get("status_code") or tool_result.get("status")
                                    if status_code:
                                        tool_span.set_attribute("http.status_code", status_code)
                                    
                        step_output = {"result": tool_result}

                    elif step_type == "branch_step":
                        expression = input_payload.get("expression")
                        on_true = input_payload.get("on_true")
                        on_false = input_payload.get("on_false")
                        
                        branch_res = evaluate_expression(expression, context)
                        next_step_name = on_true if branch_res else on_false
                        step_output = {"branch_taken": "true" if branch_res else "false", "next_step": next_step_name}

                    # 4. Process Evaluation config if defined
                    eval_config = input_payload.get("eval_config")
                    eval_score = None
                    eval_reasoning = None
                    if eval_config:
                        criteria = eval_config.get("criteria", "Verify step execution correctness.")
                        task = eval_config.get("task", f"Evaluate step execution for {step_name}")
                        eval_score, eval_reasoning = self.execute_llm_judge(
                            criteria, task, input_payload, step_output
                        )
                        
                        # Populate evaluation OTel attributes on step span
                        step_span.set_attribute("step.eval_score", eval_score)

                    # 5. Advance Workflow state + Write Checkpoint in a single Transaction
                    next_step_index = step_index + 1
                    
                    # Compute next step name (usually index+1, or routing from branch_step)
                    if step_type == "branch_step":
                        next_step_name = step_output["next_step"]
                    else:
                        next_step_name = input_payload.get("next_step", "")
                        
                    # Save checkpoint details
                    checkpoint_data = {
                        "memory_summary": f"Completed {step_name}.",
                        "memory_variables": context.get("variables", {}),
                        "pending_tool_results": {
                            tool_key: step_output.get("result") 
                            for tool_key in [f"{workflow_run_id}:{step_run_id}:{input_payload.get('tool_identifier')}:1"] 
                            if step_type == "tool_step" and step_output.get("result") is not None
                        },
                        "recent_messages": [{"role": "system", "content": f"Step {step_name} completed."}],
                        "pending_step_ids": [],
                        "next_step_name": next_step_name,
                        "checkpoint_reason": "boundary",
                        "sequence_num": next_step_index
                    }
                    
                    # Atomic checkpoint write + workflow pointer advance + step complete
                    checkpoint_id = save_atomic_checkpoint(
                        conn=conn,
                        checkpoint=checkpoint_data,
                        step_run_id=step_run_id,
                        workflow_run_id=workflow_run_id,
                        step_output=step_output,
                        next_step_index=next_step_index,
                        tenant_id=tenant_id
                    )
                    # Update eval details, tokens, and cost inside the same transaction
                    with conn.cursor() as cur:
                        cur.execute("""
                            UPDATE step_runs
                            SET input_tokens = %s,
                                output_tokens = %s,
                                cost_usd = %s
                            WHERE id = %s;
                        """, (input_tokens, output_tokens, cost_usd, step_run_id))
                        
                    if eval_score is not None:
                        with conn.cursor() as cur:
                            cur.execute("""
                                UPDATE step_runs
                                SET eval_score = %s,
                                    eval_reasoning = %s
                                WHERE id = %s;
                            """, (eval_score, eval_reasoning, step_run_id))
                    
                    conn.commit()
                    logger.info(f"Successfully completed step_run {step_run_id}")

                    # Trigger online evaluation sampler
                    try:
                        import os
                        import threading
                        from duror_worker.eval.sampler import OnlineEvalSampler, StepRun, StepStatus
                        from duror_worker.eval.suite import EvalSuite

                        suite_path = None
                        possible_paths = [
                            f"e:/duror/.evals/{workflow_name}_v1.yaml",
                            f"e:/duror/.evals/{workflow_name}.yaml",
                            f"../.evals/{workflow_name}_v1.yaml",
                            f"../.evals/{workflow_name}.yaml",
                            f".evals/{workflow_name}_v1.yaml",
                            f".evals/{workflow_name}.yaml",
                        ]
                        for p in possible_paths:
                            if os.path.exists(p):
                                suite_path = p
                                break

                        if not suite_path:
                            for d in ["e:/duror/.evals", "../.evals", ".evals"]:
                                if os.path.isdir(d):
                                    for f_name in os.listdir(d):
                                        if f_name.endswith(".yaml") or f_name.endswith(".yml"):
                                            suite_path = os.path.join(d, f_name)
                                            break
                                    if suite_path:
                                        break

                        if suite_path:
                            suite = EvalSuite.from_yaml(suite_path)
                            sampler = OnlineEvalSampler(self.db_url)
                            step_run = StepRun(
                                id=step_run_id,
                                workflow_run_id=workflow_run_id,
                                step_name=step_name,
                                step_type=step_type,
                                step_index=step_index,
                                status=StepStatus.COMPLETED,
                                input_payload=input_payload,
                                output_payload=step_output,
                                tenant_id=tenant_id
                            )
                            threading.Thread(
                                target=sampler.eval_and_store,
                                args=(step_run, suite, workflow_name),
                                daemon=True
                            ).start()
                    except Exception as eval_err:
                        logger.error(f"Failed to trigger success online eval sampler: {eval_err}")
                    
                    # Record step completed metric
                    try:
                        from duror_worker.metrics import STEP_DURATION
                        STEP_DURATION.labels(
                            workflow_name=workflow_name,
                            step_name=step_name,
                            step_type=step_type,
                            tenant_id=tenant_id,
                            outcome="completed"
                        ).observe(time.time() - step_start_time)
                    except Exception as met_err:
                        logger.warning(f"Failed to record step completion metrics: {met_err}")
                    
                    # Notify orchestrator of completion to advance workflow
                    orchestrator_url = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")
                    try:
                        import urllib.request
                        import json as _json
                        complete_payload = _json.dumps({
                            "output_payload": step_output,
                            "memory_summary": checkpoint_data["memory_summary"],
                            "memory_variables": checkpoint_data["memory_variables"],
                            "pending_tool_results": checkpoint_data["pending_tool_results"],
                            "recent_messages": checkpoint_data["recent_messages"],
                            "checkpoint_reason": checkpoint_data["checkpoint_reason"]
                        }).encode("utf-8")
                        complete_req = urllib.request.Request(
                            f"{orchestrator_url}/workflows/{workflow_run_id}/steps/{step_run_id}/complete",
                            data=complete_payload,
                            headers={"Content-Type": "application/json"},
                            method="POST"
                        )
                        urllib.request.urlopen(complete_req, timeout=5)
                    except Exception as notify_err:
                        logger.warning(f"Failed to notify orchestrator of step completion: {notify_err}")

                    # If this is the last step or there are no more steps, set workflow run to completed
                    if not next_step_name or next_step_name == "":
                        with conn.cursor() as cur:
                            cur.execute("""
                                UPDATE workflow_runs
                                SET status = 'completed',
                                    output_payload = %s,
                                    updated_at = NOW()
                                WHERE id = %s;
                            """, (psycopg2.extras.Json(step_output), workflow_run_id))
                        conn.commit()

                    return {"status": "completed", "output": step_output, "checkpoint_id": checkpoint_id}

            except Exception as execution_err:
                conn.rollback()
                logger.error(f"Error executing step_run {step_run_id}: {execution_err}")

                # Mark step failed locally and check retryability
                can_retry = self.handle_step_failure(conn, step_run_id, execution_err, step_data)
                conn.commit()

                # Trigger online evaluation sampler for failed steps
                try:
                    import os
                    import threading
                    from duror_worker.eval.sampler import OnlineEvalSampler, StepRun, StepStatus
                    from duror_worker.eval.suite import EvalSuite

                    suite_path = None
                    possible_paths = [
                        f"e:/duror/.evals/{workflow_name}_v1.yaml",
                        f"e:/duror/.evals/{workflow_name}.yaml",
                        f"../.evals/{workflow_name}_v1.yaml",
                        f"../.evals/{workflow_name}.yaml",
                        f".evals/{workflow_name}_v1.yaml",
                        f".evals/{workflow_name}.yaml",
                    ]
                    for p in possible_paths:
                        if os.path.exists(p):
                            suite_path = p
                            break

                    if not suite_path:
                        for d in ["e:/duror/.evals", "../.evals", ".evals"]:
                            if os.path.isdir(d):
                                for f_name in os.listdir(d):
                                    if f_name.endswith(".yaml") or f_name.endswith(".yml"):
                                        suite_path = os.path.join(d, f_name)
                                        break
                                if suite_path:
                                    break

                    if suite_path:
                        suite = EvalSuite.from_yaml(suite_path)
                        sampler = OnlineEvalSampler(self.db_url)
                        step_run = StepRun(
                            id=step_run_id,
                            workflow_run_id=workflow_run_id,
                            step_name=step_name,
                            step_type=step_type,
                            step_index=step_index,
                            status=StepStatus.FAILED,
                            input_payload=input_payload,
                            output_payload={},
                            tenant_id=tenant_id
                        )
                        threading.Thread(
                            target=sampler.eval_and_store,
                            args=(step_run, suite, workflow_name),
                            daemon=True
                        ).start()
                except Exception as eval_err:
                    logger.error(f"Failed to trigger failure online eval sampler: {eval_err}")

                # Record step failed metric and retry metric
                try:
                    from duror_worker.metrics import STEP_DURATION, STEP_RETRIES
                    STEP_DURATION.labels(
                        workflow_name=workflow_name,
                        step_name=step_name,
                        step_type=step_type,
                        tenant_id=tenant_id,
                        outcome="failed"
                    ).observe(time.time() - step_start_time)
                    
                    if can_retry:
                        STEP_RETRIES.labels(
                            workflow_name=workflow_name,
                            step_name=step_name,
                            step_type=step_type,
                            error_type=type(execution_err).__name__,
                            tenant_id=tenant_id
                        ).inc()
                except Exception as met_err:
                    logger.warning(f"Failed to record step failure metrics: {met_err}")

                # Notify orchestrator to trigger runTransition (creates retry step_run if can_retry)
                orchestrator_url = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")
                try:
                    import urllib.request
                    import json as _json
                    fail_payload = _json.dumps({
                        "message": str(execution_err),
                        "type": type(execution_err).__name__,
                        "can_retry": can_retry
                    }).encode("utf-8")
                    fail_req = urllib.request.Request(
                        f"{orchestrator_url}/workflows/{workflow_run_id}/steps/{step_run_id}/fail",
                        data=fail_payload,
                        headers={"Content-Type": "application/json"},
                        method="POST"
                    )
                    urllib.request.urlopen(fail_req, timeout=5)
                except Exception as notify_err:
                    logger.warning(f"Failed to notify orchestrator of step failure: {notify_err}")

                raise execution_err
            finally:
                # Always stop the heartbeat thread
                heartbeat.stop()
                heartbeat.join()
        finally:
            conn.close()
