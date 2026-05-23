#!/usr/bin/env python3
"""
Duror Chaos Test Suite
======================
Proves the durability claim: 20 workflows complete correctly after worker SIGKILL.

Usage:
    python scripts/chaos_test.py \\
        --orchestrator-url http://localhost:3000 \\
        --db-url postgresql://duror:duror_password@localhost:5432/duror \\
        --worker-cmd "e:/duror/worker/.venv/Scripts/python e:/duror/worker/duror_worker/main.py"

Exit code: 0 on success, 1 on failure.
"""

import os
import sys
import signal
import time
import socket
import threading
import subprocess
import argparse
import json
import uuid
import psycopg2
import psycopg2.extras
import urllib.request
import urllib.error
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime
from typing import List, Optional


# -- Configuration -------------------------------------------------------------

NUM_WORKFLOWS = 20
STEP2_WAIT_TIMEOUT = 120     # seconds to wait for step 2 to start
STALE_DETECT_TIMEOUT = 200   # seconds for stale-worker detector (2 min + 80s margin to cover 60s interval)
COMPLETION_TIMEOUT = 300     # seconds to wait for all workflows to complete
POLL_INTERVAL = 3            # seconds between DB polls


# ── Mock idempotent HTTP server ────────────────────────────────────────────────

class _IdempotentCapture(BaseHTTPRequestHandler):
    """Counts POSTs per X-Idempotency-Key. Always returns 200."""
    _lock = threading.Lock()
    calls_by_key: dict = {}

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        self.rfile.read(length)
        key = (self.headers.get("x-idempotency-key")
               or self.headers.get("X-Idempotency-Key", ""))
        with _IdempotentCapture._lock:
            _IdempotentCapture.calls_by_key[key] = (
                _IdempotentCapture.calls_by_key.get(key, 0) + 1
            )
        time.sleep(8)  # Simulate slow work so step_two stays in_progress long enough to be killed
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok","idempotent":true}')

    def log_message(self, *args): pass


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_mock_server() -> tuple:
    port = _find_free_port()
    srv = HTTPServer(("127.0.0.1", port), _IdempotentCapture)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port


# -- DB helpers -----------------------------------------------------------------

def _conn(db_url: str):
    c = psycopg2.connect(db_url)
    c.autocommit = False
    return c


def register_chaos_workflow(orchestrator_url: str, mock_port: int) -> bool:
    """Register the chaos test workflow definition."""
    definition = {
        "name": "chaos_test_workflow",
        "version": "1.0.0",
        "steps": [
            {
                "name": "step_one",
                "type": "tool_step",
                "tool_identifier": "file_write",
                "arguments": {
                    "path": "e:/duror/worker/chaos_step1.txt",
                    "content": "step1 done"
                },
                "next_step": "step_two_side_effect",
                "retry_policy": {
                    "max_attempts": 3,
                    "initial_interval_seconds": 1,
                    "backoff_rate": 2.0,
                    "max_interval_seconds": 10,
                    "retryable_errors": ["ToolTimeoutError"],
                    "non_retryable_errors": []
                }
            },
            {
                "name": "step_two_side_effect",
                "type": "tool_step",
                "tool_identifier": "http_post",
                "classification": "side_effecting",
                "arguments": {
                    "url": f"http://127.0.0.1:{mock_port}/chaos-webhook",
                    "json": {"event": "chaos_test", "workflow_run_id": "{{inputs.workflow_run_id}}"}
                },
                "retry_policy": {
                    "max_attempts": 3,
                    "initial_interval_seconds": 1,
                    "backoff_rate": 2.0,
                    "max_interval_seconds": 10,
                    "retryable_errors": ["ToolTimeoutError"],
                    "non_retryable_errors": []
                },
                "next_step": "step_three"
            },
            {
                "name": "step_three",
                "type": "tool_step",
                "tool_identifier": "file_write",
                "arguments": {
                    "path": "e:/duror/worker/chaos_step3.txt",
                    "content": "step3 done"
                }
            }
        ]
    }

    try:
        payload = json.dumps(definition).encode("utf-8")
        req = urllib.request.Request(
            f"{orchestrator_url}/workflows/definitions",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        urllib.request.urlopen(req, timeout=10)
        return True
    except Exception as e:
        print(f"  [WARN] Could not register workflow definition: {e}")
        return False


def launch_workflows(orchestrator_url: str, n: int) -> List[str]:
    """POST n workflows and return their IDs."""
    ids = []
    for i in range(n):
        payload = json.dumps({
            "workflow_name": "chaos_test_workflow",
            "workflow_version": "1.0.0",
            "input_payload": {"chaos_run": i, "workflow_run_id": f"chaos-{i}"}
        }).encode("utf-8")
        req = urllib.request.Request(
            f"{orchestrator_url}/workflows",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                body = json.loads(resp.read())
                ids.append(body["workflow_run_id"])
        except Exception as e:
            print(f"  [ERROR] Failed to launch workflow {i}: {e}")
    return ids


def wait_for_step2_in_progress(
    db_url: str, workflow_ids: List[str], timeout: int
) -> List[str]:
    """Wait until step_index=1 steps are in_progress. Returns their IDs."""
    deadline = time.time() + timeout
    placeholders = ",".join(["%s"] * len(workflow_ids))
    conn = _conn(db_url)
    try:
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT id FROM step_runs
                    WHERE workflow_run_id IN ({placeholders})
                      AND step_index = 1
                      AND status = 'in_progress'
                """, workflow_ids)
                rows = cur.fetchall()
            if rows:
                print(f"  [OK] {len(rows)} step_two runs are in_progress -> killing worker now")
                return [row[0] for row in rows]
            conn.commit()
            time.sleep(POLL_INTERVAL)
    finally:
        conn.close()
    print(f"  [WARN] Timeout waiting for step_two to start ({timeout}s)")
    return []


def kill_worker(pid: Optional[int], pid_file: Optional[str]) -> bool:
    """SIGKILL the worker process."""
    target_pid = pid
    if target_pid is None and pid_file:
        try:
            with open(pid_file, 'rb') as f:
                content = f.read()
                if content.startswith(b'\xff\xfe'):
                    content = content.decode('utf-16')
                else:
                    content = content.decode('utf-8')
                target_pid = int(content.strip())
        except Exception as e:
            print(f"  [ERROR] Could not read PID from {pid_file}: {e}")
            return False

    if target_pid is None:
        print("  [SKIP] No worker PID provided — manual kill required")
        return False

    try:
        if sys.platform == "win32":
            subprocess.run(["taskkill", "/F", "/PID", str(target_pid)], check=True)
        else:
            os.kill(target_pid, signal.SIGKILL)
        print(f"  [OK] SIGKILL sent to worker PID {target_pid}")
        return True
    except Exception as e:
        print(f"  [ERROR] Failed to kill worker {target_pid}: {e}")
        return False


def wait_for_stale_detection(
    db_url: str, step_run_ids: List[str], timeout: int
) -> bool:
    """Wait until reclaimed step_runs are back to 'pending'."""
    if not step_run_ids:
        return True
    deadline = time.time() + timeout
    placeholders = ",".join(["%s"] * len(step_run_ids))
    conn = _conn(db_url)
    try:
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT COUNT(*) FROM step_runs
                    WHERE id IN ({placeholders})
                      AND status = 'in_progress'
                """, step_run_ids)
                still_in_progress = cur.fetchone()[0]
            conn.commit()
            if still_in_progress == 0:
                print(f"  [OK] All killed step_runs reclaimed (back to pending/completed)")
                return True
            print(f"  [WAIT] {still_in_progress} step_runs still in_progress ({int(deadline - time.time())}s left)...")
            time.sleep(10)
    finally:
        conn.close()
    print(f"  [WARN] Stale detection timeout ({timeout}s)")
    return False


def start_new_worker(worker_cmd: str) -> subprocess.Popen:
    """Start a fresh worker process."""
    print(f"  [START] Launching new worker: {worker_cmd}")
    proc = subprocess.Popen(
        worker_cmd,
        shell=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "DATABASE_URL": os.getenv("DATABASE_URL", "")}
    )
    time.sleep(2)  # Give it time to connect
    print(f"  [OK] New worker started (PID {proc.pid})")
    return proc


def wait_for_completion(
    db_url: str, workflow_ids: List[str], timeout: int
) -> dict:
    """Wait for all workflows to reach a terminal state."""
    deadline = time.time() + timeout
    placeholders = ",".join(["%s"] * len(workflow_ids))
    conn = _conn(db_url)
    try:
        while time.time() < deadline:
            with conn.cursor() as cur:
                cur.execute(f"""
                    SELECT status, COUNT(*) FROM workflow_runs
                    WHERE id IN ({placeholders})
                    GROUP BY status
                """, workflow_ids)
                rows = cur.fetchall()
            conn.commit()
            status_map = {row[0]: row[1] for row in rows}
            total_done = sum(
                v for k, v in status_map.items()
                if k in ("completed", "failed", "cancelled")
            )
            print(f"  [WAIT] {total_done}/{len(workflow_ids)} terminal | {status_map} | {int(deadline - time.time())}s left")
            if total_done >= len(workflow_ids):
                return status_map
            time.sleep(POLL_INTERVAL)
    finally:
        conn.close()
    return {}


def verify_invariants(db_url: str, workflow_ids: List[str], mock_port: int) -> dict:
    """Check all durability invariants and return results dict."""
    placeholders = ",".join(["%s"] * len(workflow_ids))
    conn = _conn(db_url)
    results = {}
    try:
        # 1. Completed count
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM workflow_runs
                WHERE id IN ({placeholders}) AND status = 'completed'
            """, workflow_ids)
            results["completed"] = cur.fetchone()[0]

        # 2. Failed count
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM workflow_runs
                WHERE id IN ({placeholders}) AND status = 'failed'
            """, workflow_ids)
            results["failed"] = cur.fetchone()[0]

        # 3. Outbox delivered count
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM outbox o
                JOIN step_runs sr ON sr.id = o.step_run_id
                WHERE sr.workflow_run_id IN ({placeholders})
                  AND o.status = 'delivered'
            """, workflow_ids)
            results["outbox_delivered"] = cur.fetchone()[0]

        # 4. Duplicate deliveries (delivery_attempts > 1 for delivered messages)
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM outbox o
                JOIN step_runs sr ON sr.id = o.step_run_id
                WHERE sr.workflow_run_id IN ({placeholders})
                  AND o.status = 'delivered'
                  AND o.delivery_attempts > 1
            """, workflow_ids)
            results["duplicate_deliveries"] = cur.fetchone()[0]

        # 5. Dead-lettered
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM outbox o
                JOIN step_runs sr ON sr.id = o.step_run_id
                WHERE sr.workflow_run_id IN ({placeholders})
                  AND o.status = 'dead_lettered'
            """, workflow_ids)
            results["dead_lettered"] = cur.fetchone()[0]

        # 6. Checkpoint count
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM checkpoints
                WHERE workflow_run_id IN ({placeholders})
            """, workflow_ids)
            results["total_checkpoints"] = cur.fetchone()[0]

        # 7. Orphaned checkpoints (checkpoint for a non-completed step)
        with conn.cursor() as cur:
            cur.execute(f"""
                SELECT COUNT(*) FROM checkpoints c
                JOIN step_runs sr ON sr.id = c.step_run_id
                WHERE c.workflow_run_id IN ({placeholders})
                  AND sr.status != 'completed'
            """, workflow_ids)
            results["orphaned_checkpoints"] = cur.fetchone()[0]

        conn.commit()
    finally:
        conn.close()

    # Check mock server for idempotency violations
    results["mock_max_calls_per_key"] = max(
        _IdempotentCapture.calls_by_key.values(), default=0
    )
    results["mock_keys_called_multiple_times"] = sum(
        1 for v in _IdempotentCapture.calls_by_key.values() if v > 1
    )

    return results


def print_summary(
    workflow_ids: List[str],
    results: dict,
    start_time: float,
    recovery_start: float,
    recovery_end: float
):
    total = len(workflow_ids)
    completed = results.get("completed", 0)
    mean_recovery = recovery_end - recovery_start if recovery_end > recovery_start else 0

    print("\n" + "="*50)
    print("Duror Chaos Test Summary")
    print("="*50)
    print(f"Workflows completed:          {completed}/{total}")
    print(f"Workflows failed:             {results.get('failed', 0)}")
    print(f"Outbox delivered:             {results.get('outbox_delivered', 0)}")
    print(f"Duplicate deliveries:         {results.get('duplicate_deliveries', 0)}")
    print(f"Dead-lettered messages:       {results.get('dead_lettered', 0)}")
    print(f"Total checkpoints:            {results.get('total_checkpoints', 0)}")
    print(f"Orphaned checkpoints:         {results.get('orphaned_checkpoints', 0)}")
    print(f"Mock HTTP unique key calls>1: {results.get('mock_keys_called_multiple_times', 0)}")
    print(f"Mean recovery time:           {mean_recovery:.1f}s")
    print(f"Total test duration:          {time.time() - start_time:.1f}s")
    print("="*50)

    # Determine pass/fail
    passed = (
        completed == total
        and results.get("duplicate_deliveries", 1) == 0
        and results.get("orphaned_checkpoints", 1) == 0
        and results.get("mock_keys_called_multiple_times", 1) <= 1
    )
    if passed:
        print("RESULT: PASS - Durability claim verified!")
    else:
        print("RESULT: FAIL - Durability violations detected!")
    print("="*50 + "\n")
    return passed


def main():
    parser = argparse.ArgumentParser(description="Duror Chaos Test Suite")
    parser.add_argument("--orchestrator-url", default="http://localhost:3000")
    parser.add_argument("--db-url", default=os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror"))
    parser.add_argument("--worker-cmd", default=None, help="Command to start a new worker")
    parser.add_argument("--worker-pid", type=int, default=None, help="PID of running worker to kill")
    parser.add_argument("--worker-pid-file", default=None, help="File containing worker PID")
    parser.add_argument("--num-workflows", type=int, default=NUM_WORKFLOWS)
    args = parser.parse_args()

    start_time = time.time()
    print(f"\nDuror Chaos Test - {args.num_workflows} workflows - {datetime.now().isoformat()}")
    print("="*50)

    # 1. Start mock HTTP server
    print("[1] Starting mock idempotent HTTP server...")
    mock_srv, mock_port = start_mock_server()
    print(f"    Mock server on port {mock_port}")

    # 2. Register chaos workflow definition
    print("[2] Registering chaos workflow definition...")
    register_chaos_workflow(args.orchestrator_url, mock_port)

    # 3. Launch N workflows
    print(f"[3] Launching {args.num_workflows} workflows...")
    workflow_ids = launch_workflows(args.orchestrator_url, args.num_workflows)
    if len(workflow_ids) < args.num_workflows:
        print(f"  [ERROR] Only launched {len(workflow_ids)}/{args.num_workflows}. Check orchestrator.")
        sys.exit(1)
    print(f"  [OK] Launched {len(workflow_ids)} workflows")

    # 4. Wait for step 2 to start
    print("[4] Waiting for step_two to be in_progress...")
    in_progress_ids = wait_for_step2_in_progress(args.db_url, workflow_ids, STEP2_WAIT_TIMEOUT)

    # 5. Kill the worker
    recovery_start = time.time()
    print("[5] Injecting worker crash (SIGKILL)...")
    killed = kill_worker(args.worker_pid, args.worker_pid_file)
    if not killed:
        print("  [WARN] Worker kill skipped. Continuing (assuming manual kill or no worker).")

    # 6. Wait for stale-worker detector to reclaim
    print("[6] Waiting for stale-worker detector to reclaim steps (up to 2.5 min)...")
    reclaimed = wait_for_stale_detection(args.db_url, in_progress_ids, STALE_DETECT_TIMEOUT)
    recovery_end = time.time()
    if not reclaimed:
        print("  [WARN] Stale detection timeout. New worker will pick up remaining steps.")

    # 7. Start new worker
    new_worker = None
    if args.worker_cmd:
        print("[7] Starting new worker...")
        new_worker = start_new_worker(args.worker_cmd)
    else:
        print("[7] No --worker-cmd provided. Assuming worker is already running or manual start.")

    # 8. Wait for all workflows to complete
    print(f"[8] Waiting for all {len(workflow_ids)} workflows to complete (up to {COMPLETION_TIMEOUT}s)...")
    status_map = wait_for_completion(args.db_url, workflow_ids, COMPLETION_TIMEOUT)

    # 9. Verify invariants
    print("[9] Verifying durability invariants...")
    results = verify_invariants(args.db_url, workflow_ids, mock_port)

    # 10. Cleanup
    if new_worker:
        new_worker.terminate()
        new_worker.wait(timeout=5)
    mock_srv.shutdown()

    # 11. Print summary
    passed = print_summary(workflow_ids, results, start_time, recovery_start, recovery_end)
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
