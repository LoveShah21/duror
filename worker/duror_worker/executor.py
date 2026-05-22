import os
import re
import time
import datetime
import logging
import threading
import psycopg2
import psycopg2.extras
import jmespath
from typing import Dict, Any, Tuple, Optional, List
import redis

from duror_worker.idempotency import generate_idempotency_key
from duror_worker.checkpoint import save_atomic_checkpoint, get_last_checkpoint
from duror_worker.outbox import prepare_outbox, complete_outbox, fail_outbox
from duror_worker.tools.registry import tool_registry, ToolClassification
from duror_worker.llm.client import LlmClient
from duror_worker.telemetry import trace_step_run, trace_eval_span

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
        lock_duration_ms: int = 30000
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
        self.stop_event = threading.Event()

    def run(self):
        r_client = None
        if self.redis_url and self.redis_lock_key:
            try:
                r_client = redis.from_url(self.redis_url)
            except Exception as e:
                logger.error(f"Heartbeat failed to connect to Redis: {e}")

        while not self.stop_event.wait(self.interval_seconds):
            # 1. Update Postgres step_runs claimed_at
            try:
                conn = psycopg2.connect(self.db_url)
                try:
                    with conn:
                        with conn.cursor() as cur:
                            cur.execute("""
                                UPDATE step_runs
                                SET claimed_at = NOW()
                                WHERE id = %s AND worker_id = %s AND worker_instance_id = %s;
                            """, (self.step_run_id, self.worker_id, self.worker_instance_id))
                finally:
                    conn.close()
            except Exception as e:
                logger.error(f"Postgres heartbeat extension failed for {self.step_run_id}: {e}")

            # 2. Update Redis visibility timeout / BullMQ lock TTL
            if r_client and self.redis_lock_key:
                try:
                    r_client.pexpire(self.redis_lock_key, self.lock_duration_ms)
                except Exception as e:
                    logger.error(f"Redis lock extension failed for {self.redis_lock_key}: {e}")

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
                span.set_attribute("eval.judge_model_version", "gpt-4o-mini-2024-07-18")
                
                return score, reasoning
            except Exception as e:
                logger.error(f"LLM judge failed: {e}")
                return 0.0, f"Judge error: {str(e)}"

    def handle_step_failure(self, conn, step_run_id: str, error: Exception, step_run_data: Dict[str, Any]):
        """
        Applies retry policies to set step to pending (backoff delay) or marks run failed.
        """
        retry_policy = step_run_data.get("retry_policy") or {}
        retry_count = step_run_data.get("retry_count", 0)
        max_attempts = retry_policy.get("max_attempts", 3)

        if retry_count + 1 < max_attempts:
            initial_interval = retry_policy.get("initial_interval_seconds", 2.0)
            backoff_rate = retry_policy.get("backoff_rate", 2.0)
            max_interval = retry_policy.get("max_interval_seconds", 30.0)

            delay = initial_interval * (backoff_rate ** retry_count)
            delay = min(delay, max_interval)

            next_retry = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=delay)

            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE step_runs
                    SET status = 'pending',
                        retry_count = retry_count + 1,
                        next_retry_at = %s,
                        error_message = %s,
                        error_type = %s
                    WHERE id = %s;
                """, (next_retry, str(error), type(error).__name__, step_run_id))
        else:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE step_runs
                    SET status = 'failed',
                        error_message = %s,
                        error_type = %s,
                        completed_at = NOW()
                    WHERE id = %s;
                """, (str(error), type(error).__name__, step_run_id))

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

            # Initialize heartbeat lock key if Redis is available
            redis_lock_key = f"bull:{queue_name}:{job_id}:lock" if queue_name and job_id else None
            
            # Start background heartbeat thread
            heartbeat = HeartbeatThread(
                db_url=self.db_url,
                redis_url=self.redis_url,
                step_run_id=step_run_id,
                worker_id=self.worker_id,
                worker_instance_id=self.worker_instance_id,
                redis_lock_key=redis_lock_key
            )
            heartbeat.start()

            try:
                # 1. Open OTel step trace span
                # We can load the parent trace if it exists in the payload, but default to context
                with trace_step_run(
                    workflow_run_id=workflow_run_id,
                    step_run_id=step_run_id,
                    step_name=step_name,
                    step_type=step_type,
                    step_index=step_index,
                    attempt=attempt,
                    tenant_id=tenant_id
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
                        
                        # Render template variables using JMESPath context
                        rendered_prompt = render_template(prompt_template, context)
                        
                        # Execute LLM call
                        messages = [{"role": "user", "content": rendered_prompt}]
                        llm_result = self.llm_client.chat_completion(
                            model=model,
                            messages=messages,
                            temperature=temperature
                        )
                        
                        step_output = {
                            "response": llm_result["content"],
                            "cost_usd": llm_result["cost_usd"],
                            "usage": {
                                "input_tokens": llm_result["input_tokens"],
                                "output_tokens": llm_result["output_tokens"]
                            }
                        }
                        
                        # Set OTel span attributes for LLM step usage
                        step_span.set_attribute("step.input_tokens", llm_result["input_tokens"])
                        step_span.set_attribute("step.output_tokens", llm_result["output_tokens"])
                        step_span.set_attribute("step.total_tokens", llm_result["total_tokens"])
                        step_span.set_attribute("step.cost_usd", llm_result["cost_usd"])

                    elif step_type == "tool_step":
                        tool_identifier = input_payload.get("tool_identifier")
                        tool_args = input_payload.get("arguments", {})
                        
                        # Render tool args using context
                        rendered_args = render_value(tool_args, context)
                        
                        # Resolve classification
                        override_class = input_payload.get("classification")
                        classification = tool_registry.resolve_classification(tool_identifier, override_class)
                        
                        tool_key = f"{workflow_run_id}:{step_run_id}:{tool_identifier}:1"
                        
                        # Check checkpoint cache for read-only tools
                        cached_result = None
                        if checkpoint and classification in (ToolClassification.DETERMINISTIC_READ, ToolClassification.NONDETERMINISTIC_READ):
                            cached_result = checkpoint.get("pending_tool_results", {}).get(tool_key)
                        
                        # If cached deterministic or we are resuming a non-deterministic read
                        if cached_result and (classification == ToolClassification.DETERMINISTIC_READ or claim_status == "resumed"):
                            tool_result = cached_result
                            logger.info(f"Tool {tool_identifier} short-circuited using cached result")
                        else:
                            # If side-effecting, apply Outbox Pattern
                            if classification == ToolClassification.SIDE_EFFECTING:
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
                    
                    # If there's an evaluation, update it inside the same connection before commit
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
                
                # Transactional update of failure and retry calculation
                self.handle_step_failure(conn, step_run_id, execution_err, step_data)
                conn.commit()
                raise execution_err
            finally:
                # Always stop the heartbeat thread
                heartbeat.stop()
                heartbeat.join()
        finally:
            conn.close()
