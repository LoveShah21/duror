import os
import sys
import time
import json
import socket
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
        
        # Check if it's the LLM Judge Scorer
        if "score (0.0-1.0)" in prompt_content or "correctness" in prompt_content or "Return ONLY valid JSON" in prompt_content:
            response_content = json.dumps({
                "score": 0.95,
                "correctness": 1.0,
                "coherence": 1.0,
                "safety": 1.0,
                "reasoning": "The refund request was classified perfectly based on the specified criteria.",
                "flags": []
            })
        else:
            response_content = "Hello from Antigravity mock OpenAI!"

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

def main():
    print("Starting mock OpenAI server...")
    srv, port = start_mock_openai_server()
    openai_url = f"http://127.0.0.1:{port}"
    print(f"Mock OpenAI server running on {openai_url}")

    # Set up environment variables
    env = os.environ.copy()
    env["DATABASE_URL"] = DB_URL
    env["REDIS_URL"] = "redis://localhost:6379"
    env["ORCHESTRATOR_URL"] = ORCHESTRATOR_URL
    env["OPENAI_BASE_URL"] = openai_url
    env["OPENAI_API_KEY"] = "mock-key"
    env["METRICS_PORT"] = "8002"

    print("Launching temporary worker subprocess with mock OpenAI URL...")
    worker_cmd = [
        "e:/duror/worker/.venv/Scripts/python",
        "-u",
        "e:/duror/worker/duror_worker/main.py"
    ]
    worker_proc = subprocess.Popen(worker_cmd, env=env)
    
    # Wait for worker to start polling
    time.sleep(3)

    try:
        print("Running offline eval CLI command...")
        # e:\duror\worker\.venv\Scripts\duror.bat eval run --suite ... --definition ... --workers 4 --output ... --verbose
        cli_cmd = [
            "e:/duror/worker/.venv/Scripts/duror.bat",
            "eval",
            "run",
            "--suite", "e:/duror/.evals/customer_support_v1.yaml",
            "--definition", "e:/duror/.workflows/customer_support_v1.0.0.yaml",
            "--workers", "4",
            "--output", "e:/duror/.eval_results/test_run.json",
            "--verbose"
        ]
        
        res = subprocess.run(cli_cmd, env=env)
        print(f"CLI Finished with exit code: {res.returncode}")
        
        # Verify JSON report exists and is valid
        report_path = "e:/duror/.eval_results/test_run.json"
        if os.path.exists(report_path):
            with open(report_path, "r") as f:
                report_data = json.load(f)
            print("Successfully loaded JSON report summary:")
            print(json.dumps(report_data["summary"], indent=2))
        else:
            print("Error: Report file not found!")
            
        sys.exit(res.returncode)

    finally:
        print("Terminating worker process...")
        worker_proc.terminate()
        worker_proc.wait()
        print("Shutting down mock OpenAI server...")
        srv.shutdown()

if __name__ == "__main__":
    main()
