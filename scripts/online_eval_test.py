import os
import sys
import time
import json
import yaml
import socket
import urllib.request
import threading
import subprocess
import psycopg2
from http.server import HTTPServer, BaseHTTPRequestHandler

DB_URL = "postgresql://duror:duror_password@localhost:5432/duror"
ORCHESTRATOR_URL = "http://localhost:3000"

class OpenAIHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        content_length = int(self.headers.get('Content-Length', 0))
        post_data = self.rfile.read(content_length)
        body = json.loads(post_data.decode('utf-8'))
        
        messages = body.get("messages", [])
        prompt_content = messages[-1].get("content", "") if messages else ""
        
        response_content = json.dumps({
            "score": 0.95,
            "correctness": 1.0,
            "coherence": 1.0,
            "safety": 1.0,
            "reasoning": "Excellent mock response evaluation.",
            "flags": []
        })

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

def create_sample_eval_suite():
    # Create sample suite with 100% sample rate
    os.makedirs("e:/duror/.evals", exist_ok=True)
    suite = {
        "name": "customer_support_eval_suite",
        "version": "1.2.0",
        "sampler": "sample",
        "sample_rate": 1.0,  # 100% evaluation for DoD verification!
        "failure_sample_rate": 1.0,
        "pass_threshold": 0.8,
        "alert_threshold": 0.9,
        "scorers": [
            {
                "type": "llm_judge",
                "weight": 1.0,
                "llm_judge": {
                    "model": "gpt-4o-mini-2024-07-18",
                    "temperature": 0.0,
                    "run_count": 1,
                    "require_consensus": False,
                    "consensus_threshold": 0.15,
                    "prompt_template": "Input: {{input_json}}\nOutput: {{output_json}}"
                }
            }
        ],
        "test_cases": []
    }
    with open("e:/duror/.evals/customer_support_v1.yaml", "w", encoding="utf-8") as f:
        yaml.dump(suite, f)

def launch_workflow(wf_name: str, input_payload: dict) -> str:
    url = f"{ORCHESTRATOR_URL}/workflows"
    payload = {
        "workflow_name": wf_name,
        "workflow_version": "1.0.0",
        "input_payload": input_payload
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        res = json.loads(resp.read().decode("utf-8"))
        return res["workflow_run_id"]

def run_verification():
    import yaml
    
    suite_path = "e:/duror/.evals/customer_support_v1.yaml"
    suite_backup = None
    if os.path.exists(suite_path):
        print(f"Backing up existing evaluation suite at {suite_path}")
        with open(suite_path, "r", encoding="utf-8") as f:
            suite_backup = f.read()

    try:
        print("1. Preparing sample eval suite with sample_rate = 1.0...")
        create_sample_eval_suite()
        
        print("2. Starting mock OpenAI server...")
        srv, port = start_mock_openai_server()
        openai_url = f"http://127.0.0.1:{port}"
        print(f"Mock OpenAI server running on {openai_url}")

        # Set up environment
        env = os.environ.copy()
        env["DATABASE_URL"] = DB_URL
        env["REDIS_URL"] = "redis://localhost:6379"
        env["ORCHESTRATOR_URL"] = ORCHESTRATOR_URL
        env["OPENAI_BASE_URL"] = openai_url
        env["OPENAI_API_KEY"] = "mock-key"
        env["METRICS_PORT"] = "8002"

        print("3. Launching temporary worker subprocess with mock OpenAI URL...")
        worker_cmd = [
            "e:/duror/worker/.venv/Scripts/python",
            "-u",
            "e:/duror/worker/duror_worker/main.py"
        ]
        worker_proc = subprocess.Popen(worker_cmd, env=env)
        
        # Wait for worker to start polling
        time.sleep(3)

        try:
            print("4. Launching 10 workflows...")
            wf_ids = []
            for i in range(10):
                wf_id = launch_workflow(
                    "customer_support_escalation",
                    {"reason": "normal", "refund_amount": 10.0 + i}
                )
                wf_ids.append(wf_id)
                print(f"   Launched workflow run {i+1}: {wf_id}")
                time.sleep(0.5)

            print("5. Polling database until all 10 workflows completed...")
            start_time = time.time()
            while True:
                if time.time() - start_time > 120:
                    print("   [ERROR] Timeout waiting for workflow completion (120s)")
                    break
                
                conn = psycopg2.connect(DB_URL)
                try:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT COUNT(*) FROM workflow_runs WHERE id::text = ANY(%s) AND status = 'completed';",
                        (wf_ids,)
                    )
                    completed_count = cur.fetchone()[0]
                    print(f"   Completed workflows: {completed_count}/10")
                    if completed_count == 10:
                        break
                finally:
                    conn.close()
                time.sleep(3)

            # Give background evaluation threads a few seconds to commit to DB
            print("6. Waiting for background evaluation threads to commit...")
            time.sleep(5)

            print("7. Verifying step_runs table for non-null eval_score...")
            conn = psycopg2.connect(DB_URL)
            try:
                cur = conn.cursor()
                cur.execute("""
                    SELECT id, eval_score, eval_passed, eval_judge_model, eval_ran_at 
                    FROM step_runs 
                    WHERE workflow_run_id::text = ANY(%s);
                """, (wf_ids,))
                rows = cur.fetchall()
                
                non_null_count = sum(1 for row in rows if row[1] is not None)
                print(f"   Verification: {non_null_count}/10 step_runs have non-null eval_score")
                
                if non_null_count == 10:
                    print("\n   [SUCCESS] All 10 workflow runs populated eval_score successfully!")
                    success = True
                else:
                    print(f"\n   [FAILURE] Only {non_null_count}/10 had non-null eval_score.")
                    success = False
            finally:
                conn.close()

        finally:
            print("Terminating worker process...")
            worker_proc.terminate()
            worker_proc.wait()
            print("Shutting down mock OpenAI server...")
            srv.shutdown()

    finally:
        if suite_backup is not None:
            print(f"Restoring original evaluation suite at {suite_path}")
            with open(suite_path, "w", encoding="utf-8") as f:
                f.write(suite_backup)
        elif os.path.exists(suite_path):
            print(f"Cleaning up sample evaluation suite at {suite_path}")
            try:
                os.remove(suite_path)
            except Exception:
                pass

    if not success:
        sys.exit(1)
    else:
        sys.exit(0)

if __name__ == "__main__":
    run_verification()
