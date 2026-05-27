import os
import sys
import time
import json
import socket
import threading
import subprocess
import urllib.request
import urllib.error
import pytest
import psycopg2
import uuid
from http.server import HTTPServer, BaseHTTPRequestHandler

DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")

class MockOpenAIHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        # Return a response with some usage tokens so that it costs > 0.001 USD
        # e.g., 10,000 input, 5,000 output tokens on gpt-4o-mini
        response_data = {
            "id": "chatcmpl-mock-cost-123",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": "gpt-4o-mini",
            "usage": {
                "prompt_tokens": 10000,
                "completion_tokens": 5000,
                "total_tokens": 15000
            },
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": "Hello! I am cost mock"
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

def test_cost_ceiling_graceful_abort():
    # 1. Start mock OpenAI server
    port = find_free_port()
    srv = HTTPServer(("127.0.0.1", port), MockOpenAIHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    # 2. Register test workflow with absurdly low ceiling
    definition = {
        "name": "cost_ceiling_test_workflow",
        "version": "1.0.0",
        "cost_policy": {
            "ceiling_usd": 0.001,
            "warn_at_pct": 0.50,
            "on_exceed": "hard_fail"
        },
        "steps": [
            {
                "name": "step_one",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "Echo some text",
                "next_step": "step_two"
            },
            {
                "name": "step_two",
                "type": "llm_step",
                "model": "gpt-4o-mini",
                "prompt": "This should not run because of cost ceiling"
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
    except Exception as e:
        srv.shutdown()
        pytest.fail(f"Failed to register cost definition: {e}")

    # Clear prompt cache before running to prevent cache hits
    try:
        conn = psycopg2.connect(DB_URL)
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM prompt_cache;")
        conn.close()
    except Exception as e:
        print(f"Warning: Failed to clear prompt cache: {e}")

    # 3. Start worker subprocess
    env = os.environ.copy()
    env["OPENAI_BASE_URL"] = f"http://127.0.0.1:{port}/v1"
    env["OPENAI_API_KEY"] = "mock-key"
    env["DATABASE_URL"] = DB_URL
    env["REDIS_URL"] = "redis://localhost:6379"
    env["ORCHESTRATOR_URL"] = ORCHESTRATOR_URL
    env["METRICS_PORT"] = "8005"
    
    worker_script = os.path.join(os.path.dirname(__file__), "../duror_worker/main.py")
    worker_proc = subprocess.Popen([sys.executable, "-u", worker_script], env=env)

    # 4. Launch workflow run
    launch_payload = json.dumps({
        "workflow_name": "cost_ceiling_test_workflow",
        "workflow_version": "1.0.0",
        "input_payload": {"unique_id": str(uuid.uuid4())}
    }).encode("utf-8")
    
    workflow_run_id = None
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
    except Exception as e:
        worker_proc.terminate()
        srv.shutdown()
        pytest.fail(f"Failed to launch workflow: {e}")

    # 5. Poll database until failed due to cost ceiling exceed
    conn = psycopg2.connect(DB_URL)
    status = "pending"
    failure_reason = None
    try:
        start_time = time.time()
        while status not in ("completed", "failed", "cancelled") and time.time() - start_time < 30:
            time.sleep(1)
            with conn.cursor() as cur:
                cur.execute("SELECT status, failure_reason FROM workflow_runs WHERE id = %s;", (workflow_run_id,))
                row = cur.fetchone()
                if row:
                    status, failure_reason = row
    finally:
        conn.close()
        worker_proc.terminate()
        worker_proc.wait()
        srv.shutdown()

    # 6. Assertions
    assert status == "failed", f"Expected failed status, got {status}"
    assert failure_reason is not None, "Expected failure_reason to be populated"
    assert "exceeded cost ceiling" in failure_reason, f"Expected cost ceiling exceeded message in failure_reason, got: {failure_reason}"
