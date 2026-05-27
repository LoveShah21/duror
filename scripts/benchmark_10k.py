#!/usr/bin/env python3
"""
Duror 10k Synthetic Benchmark
=============================
Validates system performance, prompt caching, cost controls, and crash recovery
over 10,000 synthetic workflow runs under chaos.

Chaos Injections:
- Every 100th workflow: worker self-kills mid-step-2 (SIGKILL).
- Every 50th workflow: simulate a tool timeout (sleep 35s, triggering the worker's stale detector).
- Every 200th workflow: judge flakiness (FlakyEvalError in LLM Judge).
"""

import os
import sys
import time
import json
import signal
import socket
import threading
import subprocess
import urllib.request
import urllib.error
import psycopg2
import psycopg2.extras
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

# -- Configuration -------------------------------------------------------------
DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
ORCHESTRATOR_URL = os.getenv("ORCHESTRATOR_URL", "http://localhost:3000")
NUM_WORKFLOWS = 10000
CONCURRENT_LAUNCHES = 30  # Keep orchestrator launches stable
NUM_WORKERS = 8           # Number of parallel workers
POLL_INTERVAL = 0.05      # Worker poll interval

# -- Register Benchmark Workflow -----------------------------------------------
def register_benchmark_workflow():
    definition = {
        "name": "synthetic_benchmark_workflow",
        "version": "1.0.0",
        "steps": [
            {
                "name": "classify",
                "type": "llm_step",
                "model": "mock-gpt-4o-mini",
                "prompt": "Classify this text as positive, negative, or neutral: {{input.text}} (index: {{input.benchmark_index}})",
                "checkpoint_boundary": True,
                "retry_policy": {
                    "max_attempts": 3,
                    "initial_interval_seconds": 0.5,
                    "backoff_rate": 2.0,
                    "max_interval_seconds": 5.0
                },
                "next_step": "summarize"
            },
            {
                "name": "summarize",
                "type": "llm_step",
                "model": "mock-gpt-4o-mini",
                "prompt": "Summarize in one sentence: {{input.text}} (index: {{input.benchmark_index}})",
                "checkpoint_boundary": False,
                "next_step": "validate"
            },
            {
                "name": "validate",
                "type": "tool_step",
                "tool_identifier": "echo_tool",
                "arguments": {
                    "text": "{{steps.summarize.output.response}}",
                    "simulate_timeout": "{{inputs.simulate_timeout}}"
                },
                "checkpoint_boundary": True
            }
        ]
    }
    
    payload = json.dumps(definition).encode("utf-8")
    req = urllib.request.Request(
        f"{ORCHESTRATOR_URL}/workflows/definitions",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    try:
        urllib.request.urlopen(req, timeout=10)
        print("[OK] Registered synthetic_benchmark_workflow successfully.")
    except Exception as e:
        print(f"[ERROR] Failed to register workflow definition: {e}")
        sys.exit(1)

# -- Database & Redis Reset ---------------------------------------------------
def reset_database_and_redis():
    print("Resetting database tables and Redis counters for a clean baseline...")
    conn = psycopg2.connect(DB_URL)
    try:
        with conn:
            with conn.cursor() as cur:
                # Clear all previous runs and cache to ensure clean benchmark metrics
                cur.execute("TRUNCATE TABLE step_runs CASCADE;")
                cur.execute("TRUNCATE TABLE workflow_runs CASCADE;")
                cur.execute("TRUNCATE TABLE outbox CASCADE;")
                cur.execute("TRUNCATE TABLE prompt_cache CASCADE;")
                cur.execute("TRUNCATE TABLE tool_invocations CASCADE;")
                cur.execute("TRUNCATE TABLE checkpoints CASCADE;")
        print("[OK] Database tables truncated successfully.")
    except Exception as e:
        print(f"[ERROR] Failed to reset database: {e}")
        sys.exit(1)
    finally:
        conn.close()

    try:
        import redis
        r = redis.from_url("redis://localhost:6379")
        r.delete("duror:benchmark:flaky_eval_count")
        print("[OK] Redis flaky eval counter deleted.")
    except Exception as re_err:
        print(f"Warning: Failed to reset Redis counter: {re_err}")

# -- Worker Process Pool Manager -----------------------------------------------
class WorkerPool:
    def __init__(self, size: int):
        self.size = size
        self.processes = []
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.monitor_thread = None

    def start_worker(self, index: int):
        env = os.environ.copy()
        env["DATABASE_URL"] = DB_URL
        env["REDIS_URL"] = "redis://localhost:6379"
        env["ORCHESTRATOR_URL"] = ORCHESTRATOR_URL
        env["METRICS_PORT"] = str(8100 + index)
        
        worker_script = "worker/duror_worker/main.py"
        # Spawn worker process
        proc = subprocess.Popen(
            [sys.executable, "-u", worker_script, "--poll-interval", str(POLL_INTERVAL), "--worker-id", f"bench-worker-{index}"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL
        )
        return proc

    def start(self):
        with self.lock:
            for i in range(self.size):
                proc = self.start_worker(i)
                self.processes.append((i, proc))
        
        self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor_thread.start()

    def _monitor_loop(self):
        while not self.stop_event.is_set():
            time.sleep(1)
            with self.lock:
                for idx, (worker_idx, proc) in enumerate(list(self.processes)):
                    # Check if process terminated
                    if proc.poll() is not None:
                        # Process died (or was killed by SIGKILL self-injection)
                        # Immediately respawn a replacement!
                        new_proc = self.start_worker(worker_idx)
                        self.processes[idx] = (worker_idx, new_proc)

    def stop(self):
        self.stop_event.set()
        with self.lock:
            for _, proc in self.processes:
                try:
                    proc.terminate()
                    proc.wait(timeout=2)
                except Exception:
                    try:
                        proc.kill()
                    except Exception:
                        pass
            self.processes.clear()

# -- Launch Thread Function ----------------------------------------------------
def launch_workflow(idx: int) -> str:
    simulate_timeout = (idx > 0 and idx % 50 == 0)
    
    payload = {
        "workflow_name": "synthetic_benchmark_workflow",
        "workflow_version": "1.0.0",
        "input_payload": {
            "text": "Chaos benchmark run content",
            "benchmark_index": idx,
            "simulate_timeout": simulate_timeout
        }
    }
    
    req = urllib.request.Request(
        f"{ORCHESTRATOR_URL}/workflows",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read())
            return body["workflow_run_id"]
    except Exception as e:
        print(f"[LAUNCH ERROR] Failed for index {idx}: {e}")
        return ""

# -- Main Benchmark Execution --------------------------------------------------
def main():
    print("=" * 60)
    print(" DUROR 10K SYNTHETIC BENCHMARK ")
    print("=" * 60)
    print(f"Timestamp: {datetime.now().isoformat()}")
    print(f"Database URL: {DB_URL}")
    print(f"Orchestrator URL: {ORCHESTRATOR_URL}")
    print(f"Total Workflows: {NUM_WORKFLOWS}")
    print(f"Worker Pool Size: {NUM_WORKERS}")
    print("=" * 60)

    # 1. Reset database and Redis
    reset_database_and_redis()

    # 2. Register benchmark workflow
    register_benchmark_workflow()

    # 3. Start worker processes
    print("\nStarting worker process pool...")
    pool = WorkerPool(NUM_WORKERS)
    pool.start()
    print(f"[OK] Worker pool of size {NUM_WORKERS} is active.")

    # 4. Launch 10,000 workflows
    print("\nLaunching 10,000 workflows concurrently in threads...")
    workflow_ids = []
    start_time = time.time()
    
    # We use ThreadPoolExecutor to launch them concurrently
    with ThreadPoolExecutor(max_workers=CONCURRENT_LAUNCHES) as executor:
        futures = {executor.submit(launch_workflow, i): i for i in range(1, NUM_WORKFLOWS + 1)}
        for future in as_completed(futures):
            wf_id = future.result()
            if wf_id:
                workflow_ids.append(wf_id)
            
            completed_launches = len(workflow_ids)
            if completed_launches % 1000 == 0:
                print(f"  Launched {completed_launches}/{NUM_WORKFLOWS} workflows...")

    launch_duration = time.time() - start_time
    print(f"[OK] Successfully launched {len(workflow_ids)} workflows in {launch_duration:.2f}s.")

    # 5. Monitor progress in database until all are terminal
    print("\nWaiting for all runs to reach terminal status in DB...")
    conn = psycopg2.connect(DB_URL)
    
    total_expected = len(workflow_ids)
    completed_runs = 0
    failed_runs = 0
    
    try:
        last_print = 0
        while True:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("""
                        SELECT status, COUNT(*) FROM workflow_runs
                        GROUP BY status;
                    """)
                    rows = cur.fetchall()
            
            stats = {row[0]: row[1] for row in rows}
            completed_runs = stats.get("completed", 0)
            failed_runs = stats.get("failed", 0)
            running_runs = stats.get("running", 0)
            paused_runs = stats.get("paused_needs_review", 0)
            
            total_done = completed_runs + failed_runs
            
            # Print status every 5 seconds or when done
            current_time = time.time()
            if current_time - last_print >= 5 or total_done >= total_expected:
                print(f"  Progress: {total_done}/{total_expected} completed | Completed: {completed_runs} | Failed: {failed_runs} | Running: {running_runs} | Paused: {paused_runs}")
                last_print = current_time
            
            if total_done >= total_expected:
                break
                
            time.sleep(2.0)
    finally:
        conn.close()

    total_duration = time.time() - start_time
    print(f"\n[OK] All {total_expected} workflows completed execution in {total_duration:.2f}s!")

    # 6. Stop workers
    print("Stopping worker pool...")
    pool.stop()
    print("[OK] Worker pool stopped.")

    # 7. Collect Metrics & Invariants
    print("\nCollecting benchmark metrics from PostgreSQL database...")
    conn = psycopg2.connect(DB_URL)
    results = {}
    try:
        with conn:
            with conn.cursor() as cur:
                # Durations
                cur.execute("""
                    SELECT 
                        EXTRACT(EPOCH FROM (updated_at - created_at)) as duration
                    FROM workflow_runs;
                """)
                durations = [float(row[0]) for row in cur.fetchall() if row[0] is not None]
                durations.sort()
                
                # Average and Percentiles
                mean_duration = sum(durations) / len(durations) if durations else 0
                p50_duration = durations[len(durations) // 2] if durations else 0
                p95_duration = durations[int(len(durations) * 0.95)] if durations else 0
                p99_duration = durations[int(len(durations) * 0.99)] if durations else 0
                
                # Cost
                cur.execute("SELECT SUM(total_cost_usd), AVG(total_cost_usd) FROM workflow_runs;")
                total_cost, avg_cost = cur.fetchone()
                total_cost = float(total_cost or 0.0)
                avg_cost = float(avg_cost or 0.0)
                
                # Prompt cache stats
                cur.execute("SELECT COUNT(*), SUM(hit_count), SUM(hit_count * cost_usd) FROM prompt_cache;")
                misses, hits, cost_saved = cur.fetchone()
                misses = int(misses or 0)
                hits = int(hits or 0)
                cost_saved = float(cost_saved or 0.0)
                
                # Invariants checks
                cur.execute("SELECT COUNT(*) FROM outbox WHERE status = 'delivered' AND delivery_attempts > 1;")
                duplicate_outbox_deliveries = cur.fetchone()[0]
                
                cur.execute("""
                    SELECT COUNT(*) FROM checkpoints c 
                    JOIN step_runs sr ON sr.id = c.step_run_id 
                    WHERE sr.status != 'completed';
                """)
                orphaned_checkpoints = cur.fetchone()[0]
                
                # Sampler eval stats from step_runs
                cur.execute("SELECT COUNT(*), AVG(eval_score) FROM step_runs WHERE eval_score IS NOT NULL;")
                eval_sample_count, mean_eval_score = cur.fetchone()
                eval_sample_count = int(eval_sample_count or 0)
                mean_eval_score = float(mean_eval_score or 0.0)
                
                # Crashed workflow runs that recovered successfully
                # Crashed runs have index % 100 == 0. Total crashed runs = 100.
                # If they are completed, they recovered!
                cur.execute("""
                    SELECT COUNT(*) FROM workflow_runs 
                    WHERE status = 'completed' AND (input_payload->>'benchmark_index')::int % 100 = 0;
                """)
                recovered_after_crash = cur.fetchone()[0]

        # Fetch flaky eval count from Redis (each flaky eval is run 3 times, so divide by 3)
        flaky_evals = 0
        try:
            import redis
            r = redis.from_url("redis://localhost:6379")
            redis_flaky = r.get("duror:benchmark:flaky_eval_count")
            if redis_flaky:
                flaky_evals = int(int(redis_flaky) / 3)
        except Exception as re_err:
            print(f"Warning: Failed to fetch flaky eval count from Redis: {re_err}")

        # Calculate percentages
        success_rate = (completed_runs / total_expected) * 100 if total_expected else 0
        failed_rate = (failed_runs / total_expected) * 100 if total_expected else 0
        recovery_rate = (recovered_after_crash / 100) * 100
        
        # Calculate prompt cache hit rate
        total_cache_calls = hits + misses
        cache_hit_rate = (hits / total_cache_calls) * 100 if total_cache_calls else 0
        
        # Compile Summary
        summary = {
            "total_launched": total_expected,
            "completed_success": completed_runs,
            "success_rate_pct": success_rate,
            "failed_non_retryable": failed_runs,
            "failed_rate_pct": failed_rate,
            "recovered_after_crash": recovered_after_crash,
            "recovery_rate_pct": recovery_rate,
            "mean_duration_sec": mean_duration,
            "p50_duration_sec": p50_duration,
            "p95_duration_sec": p95_duration,
            "p99_duration_sec": p99_duration,
            "mean_cost_per_workflow": avg_cost,
            "total_estimated_cost": total_cost,
            "prompt_cache_hit_rate_pct": cache_hit_rate,
            "estimated_cost_saved_usd": cost_saved,
            "duplicate_outbox_deliveries": duplicate_outbox_deliveries,
            "orphaned_checkpoints": orphaned_checkpoints,
            "eval_sample_count": eval_sample_count,
            "mean_eval_score": mean_eval_score,
            "flaky_evals": flaky_evals
        }
        
        # Print Summary Report
        print("\n" + "=" * 60)
        print(" Benchmark Summary Report ")
        print("=" * 60)
        print(f"Total workflows launched:        {summary['total_launched']:,}")
        print(f"Completed successfully:          {summary['completed_success']:,} ({summary['success_rate_pct']:.2f}%)")
        print(f"Failed (non-retriable):          {summary['failed_non_retryable']:,} ({summary['failed_rate_pct']:.2f}%)")
        print(f"Recovered after crash:           {summary['recovered_after_crash']:,} ({summary['recovery_rate_pct']:.2f}%)")
        print(f"Mean end-to-end duration:        {summary['mean_duration_sec']:.2f}s")
        print(f"P50 end-to-end duration:         {summary['p50_duration_sec']:.2f}s")
        print(f"P95 end-to-end duration:         {summary['p95_duration_sec']:.2f}s")
        print(f"P99 end-to-end duration:         {summary['p99_duration_sec']:.2f}s")
        print(f"Mean cost per workflow:          ${summary['mean_cost_per_workflow']:.6f}")
        print(f"Total estimated cost:            ${summary['total_estimated_cost']:.2f}")
        print(f"Prompt cache hit rate:           {summary['prompt_cache_hit_rate_pct']:.2f}%")
        print(f"Estimated cost saved (cache):    ${summary['estimated_cost_saved_usd']:.2f}")
        print(f"Duplicate outbox deliveries:     {summary['duplicate_outbox_deliveries']}")
        print(f"Orphaned checkpoints:            {summary['orphaned_checkpoints']}")
        print(f"Eval sample count:               {summary['eval_sample_count']:,} ({summary['eval_sample_count'] / (total_expected * 3) * 100:.2f}% of steps)")
        print(f"Mean eval score:                 {summary['mean_eval_score']:.4f}")
        print(f"Flaky evals:                     {summary['flaky_evals']}")
        print("=" * 60)

        # 8. Write JSON Report File
        os.makedirs("benchmark_results", exist_ok=True)
        filename = f"benchmark_results/{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(filename, "w") as f:
            json.dump(summary, f, indent=2)
        print(f"Benchmark results saved successfully to: {filename}")
        print("=" * 60 + "\n")

    except Exception as e:
        print(f"[ERROR] Failed to compile metrics: {e}")
    finally:
        conn.close()

if __name__ == "__main__":
    main()
