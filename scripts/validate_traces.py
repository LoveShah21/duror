#!/usr/bin/env python3
import os
import sys
import time
import json
import socket
import threading
import subprocess
import urllib.request
import urllib.error
import psycopg2
from http.server import HTTPServer, BaseHTTPRequestHandler

DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")

class OpenAIHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        content_length = int(self.headers.get('Content-Length', 0))
        post_data = self.rfile.read(content_length)
        body = json.loads(post_data.decode('utf-8'))
        
        messages = body.get("messages", [])
        prompt_content = messages[-1].get("content", "") if messages else ""
        
        if "JSON" in prompt_content or "score" in prompt_content or "criteria" in prompt_content:
            response_content = json.dumps({
                "score": 0.95,
                "reasoning": "The response perfectly meets all criteria and is extremely friendly, correct, and structured."
            })
        else:
            response_content = "Hello from Antigravity! This is a friendly mock completion. Here is a joke: why did the agent cross the road? To validate OTel traces! Summary: Week 3 focus completed beautifully. Roadmap: Week 4 focuses on Production Hardening. Bullet points: * Item 1 * Item 2. Goodbye with a nice quote: Antigravity is beautiful!"

        response_data = {
            "id": "chatcmpl-mock-12345",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": "gpt-4o-mini-2024-07-18",
            "usage": {
                "prompt_tokens": 15,
                "completion_tokens": 20,
                "total_tokens": 35
            },
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": response_content
                    },
                    "finish_reason": "stop",
                    "index": 0
                }
            ]
        }
        
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(response_data).encode('utf-8'))

    def log_message(self, *args):
        pass

def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]

def start_mock_openai_server() -> tuple:
    port = find_free_port()
    srv = HTTPServer(("127.0.0.1", port), OpenAIHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port

def run_workflow_to_completion(mock_openai_port: int) -> tuple:
    print("1. Registering 5-step test workflow definition...")
    
    definition = {
        "name": "trace_validation_workflow",
        "version": "1.0.0",
        "steps": [
            {
                "name": "step_one",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Say hello to Antigravity",
                "next_step": "step_two",
                "eval_config": {
                    "criteria": "Response contains a greeting.",
                    "task": "Check if output is friendly"
                }
            },
            {
                "name": "step_two",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Generate a short joke",
                "next_step": "step_three",
                "eval_config": {
                    "criteria": "Response is funny.",
                    "task": "Check humor content"
                }
            },
            {
                "name": "step_three",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Summarize the progress of Week 3 Focus",
                "next_step": "step_four",
                "eval_config": {
                    "criteria": "Response is brief.",
                    "task": "Check length limit"
                }
            },
            {
                "name": "step_four",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Outline week 4 roadmap",
                "next_step": "step_five",
                "eval_config": {
                    "criteria": "Outline has bullet points.",
                    "task": "Verify structure"
                }
            },
            {
                "name": "step_five",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Say goodbye with a nice quote",
                "eval_config": {
                    "criteria": "Response is polite.",
                    "task": "Verify politeness"
                }
            }
        ]
    }
    
    try:
        payload = json.dumps(definition).encode("utf-8")
        req = urllib.request.Request(
            f"{ORCHESTRATOR_URL}/workflows/definitions",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        urllib.request.urlopen(req, timeout=10)
        print("   Workflow definition registered successfully.")
    except Exception as e:
        print(f"   [ERROR] Failed to register workflow definition: {e}")
        sys.exit(1)

    print("2. Starting temporary worker subprocess with mock OpenAI URL...")
    env = os.environ.copy()
    env["OPENAI_BASE_URL"] = f"http://127.0.0.1:{mock_openai_port}/v1"
    env["OPENAI_API_KEY"] = "mock-key"
    env["DATABASE_URL"] = DB_URL
    env["REDIS_URL"] = "redis://localhost:6379"
    env["ORCHESTRATOR_URL"] = ORCHESTRATOR_URL
    env["METRICS_PORT"] = "8002"
    
    worker_script = os.path.join(os.path.dirname(__file__), "../worker/duror_worker/main.py")
    worker_proc = subprocess.Popen([sys.executable, "-u", worker_script], env=env)

    print("3. Launching workflow run...")
    launch_payload = json.dumps({
        "workflow_name": "trace_validation_workflow",
        "workflow_version": "1.0.0",
        "input_payload": {"test": "traces"}
    }).encode("utf-8")
    
    try:
        req = urllib.request.Request(
            f"{ORCHESTRATOR_URL}/workflows",
            data=launch_payload,
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read())
            workflow_run_id = body["workflow_run_id"]
            print(f"   Workflow run launched. ID: {workflow_run_id}")
    except Exception as e:
        print(f"   [ERROR] Failed to launch workflow: {e}")
        worker_proc.terminate()
        sys.exit(1)

    print("4. Polling database until completed...")
    conn = psycopg2.connect(DB_URL)
    status = "pending"
    try:
        start_time = time.time()
        while status not in ("completed", "failed", "cancelled"):
            if time.time() - start_time > 120:
                print("   [ERROR] Timeout waiting for workflow completion (120s)")
                worker_proc.terminate()
                sys.exit(1)
            time.sleep(2)
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM workflow_runs WHERE id = %s;", (workflow_run_id,))
                row = cur.fetchone()
                if row:
                    status = row[0]
                    print(f"   Current status: {status}")
    finally:
        conn.close()

    # Terminate worker process
    worker_proc.terminate()
    worker_proc.wait()

    if status != "completed":
        print(f"   [ERROR] Workflow finished with unexpected status: {status}")
        sys.exit(1)
        
    print("   Workflow run completed successfully!")
    return workflow_run_id

def validate_trace(workflow_run_id: str):
    print("\n5. Retrieving OTel trace ID from database...")
    conn = psycopg2.connect(DB_URL)
    otel_trace_id = None
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT otel_trace_id FROM workflow_runs WHERE id = %s;", (workflow_run_id,))
            row = cur.fetchone()
            if row:
                otel_trace_id = row[0]
    finally:
        conn.close()

    if not otel_trace_id:
        print("   [ERROR] No otel_trace_id found in database for this workflow run")
        sys.exit(1)
        
    print(f"   Found OTel trace ID: {otel_trace_id}")
    
    print("   Sleeping 8s to ensure Jaeger receives and batches all spans...")
    time.sleep(8)

    print("6. Querying Jaeger API for trace details...")
    trace_data = None
    
    endpoints = [
        f"http://localhost:16686/api/traces/{otel_trace_id}",
        f"http://localhost:16686/jaeger/api/traces/{otel_trace_id}",
        f"http://localhost:16686/api/traces?service=duror-orchestrator"
    ]
    
    for url in endpoints:
        print(f"   Trying Jaeger URL: {url}")
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw_body = resp.read()
                parsed = json.loads(raw_body)
                if parsed and "data" in parsed and len(parsed["data"]) > 0:
                    trace_data = parsed["data"]
                    if url.endswith("duror-orchestrator"):
                        found = False
                        for t in trace_data:
                            if t.get("traceID") == otel_trace_id or t.get("traceID") == otel_trace_id.lower():
                                trace_data = [t]
                                found = True
                                break
                        if not found:
                            trace_data = None
                            continue
                    print(f"   Successfully retrieved trace from Jaeger!")
                    break
        except Exception as e:
            print(f"   [WARN] Jaeger query failed on {url}: {e}")

    if not trace_data:
        print("   [ERROR] Failed to query trace from Jaeger API. Trace might not be exported yet.")
        sys.exit(1)

    trace_obj = trace_data[0]
    spans = trace_obj.get("spans", [])
    print(f"   Total spans in trace: {len(spans)}")

    def get_span_tags(span):
        return {tag["key"]: tag["value"] for tag in span.get("tags", [])}

    # 1. Assert: Root span exists with correct workflow.id
    root_span = None
    for span in spans:
        if span.get("operationName", "").startswith("workflow_run"):
            root_span = span
            break

    assert root_span is not None, "Root span workflow_run must exist"
    root_tags = get_span_tags(root_span)
    assert root_tags.get("workflow.id") == workflow_run_id, f"Root span workflow.id tag ({root_tags.get('workflow.id')}) must match workflow_run_id ({workflow_run_id})"
    print("   [PASS] Assertion 1: Root span exists and workflow.id tag matches workflow_run_id.")

    # 2. Assert: Exactly 5 child step spans exist
    step_spans = []
    for span in spans:
        if span.get("operationName", "").startswith("step_run:"):
            step_spans.append(span)

    assert len(step_spans) == 5, f"Expected exactly 5 child step spans, but got {len(step_spans)}"
    print("   [PASS] Assertion 2: Exactly 5 child step spans exist.")

    # 3. Assert: Each step span has a nested llm_call span with gen_ai.usage.input_tokens set
    # and a nested eval span with eval.passed attribute
    for step_span in step_spans:
        step_id = step_span.get("spanID")
        step_name = step_span.get("operationName")
        
        llm_child = None
        eval_child = None
        
        for span in spans:
            parent_id = None
            for ref in span.get("references", []):
                if ref["refType"] == "CHILD_OF":
                    parent_id = ref["spanID"]
                    break
            
            if parent_id == step_id:
                op_name = span.get("operationName")
                if op_name == "llm_call":
                    llm_child = span
                elif op_name == "eval_span":
                    eval_child = span

        assert llm_child is not None, f"Step {step_name} must have a nested llm_call span"
        llm_tags = get_span_tags(llm_child)
        assert "gen_ai.usage.input_tokens" in llm_tags, f"llm_call in {step_name} must have gen_ai.usage.input_tokens set"
        
        assert eval_child is not None, f"Step {step_name} must have a nested eval span"
        eval_tags = get_span_tags(eval_child)
        assert "eval.passed" in eval_tags, f"eval span in {step_name} must have eval.passed set"

    print("   [PASS] Assertion 3: All step spans have nested llm_call spans with input_tokens, and nested eval spans with eval.passed.")

    # 4. Assert: No orphaned spans
    span_ids = {span["spanID"] for span in spans}
    for span in spans:
        if span["spanID"] == root_span["spanID"]:
            continue
        parent_found = False
        for ref in span.get("references", []):
            if ref["refType"] == "CHILD_OF" and ref["spanID"] in span_ids:
                parent_found = True
                break
        assert parent_found, f"Span {span.get('operationName')} ({span['spanID']}) is an orphan with no valid parent span in trace"
        
    print("   [PASS] Assertion 4: Zero orphaned spans in trace.")

    # 5. Assert: Total duration of root span >= sum of step span durations (sanity check)
    root_duration = root_span.get("duration", 0)
    steps_total_duration = sum(step.get("duration", 0) for step in step_spans)
    assert root_duration >= steps_total_duration, f"Root span duration ({root_duration}us) must be >= sum of step spans ({steps_total_duration}us)"
    print(f"   [PASS] Assertion 5: Root span duration ({root_duration}us) >= sum of step durations ({steps_total_duration}us).")

    print("\n=======================================================")
    print("ALL WEEK 3 TRACE VALIDATIONS PASSED SUCCESSFULLY!")
    print("=======================================================")

if __name__ == "__main__":
    server, port = start_mock_openai_server()
    print(f"Started mock OpenAI server on port {port}")
    try:
        workflow_run_id = run_workflow_to_completion(port)
        validate_trace(workflow_run_id)
    finally:
        server.shutdown()
        print("Mock OpenAI server shut down.")
