"""
Spawn extra worker processes for the Duror 10k benchmark.
This script handles env properly and monitors worker health.
"""
import os
import sys
import time
import subprocess

NUM_EXTRA_WORKERS = 40
WORKER_SCRIPT = r"e:\duror\worker\duror_worker\main.py"
PYTHON_EXE = r"e:\duror\worker\.venv\Scripts\python.exe"

BASE_ENV = dict(os.environ)
BASE_ENV["DATABASE_URL"] = "postgresql://duror:duror_password@localhost:5432/duror"
BASE_ENV["REDIS_URL"] = "redis://localhost:6379"
BASE_ENV["ORCHESTRATOR_URL"] = "http://localhost:3000"
# Remove METRICS_PORT so no port binding
BASE_ENV.pop("METRICS_PORT", None)

print(f"Spawning {NUM_EXTRA_WORKERS} extra worker processes...")
procs = []

for i in range(NUM_EXTRA_WORKERS):
    env = BASE_ENV.copy()
    proc = subprocess.Popen(
        [PYTHON_EXE, "-u", WORKER_SCRIPT, "--poll-interval", "0.05", "--worker-id", f"extra-worker-{i}"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        cwd=r"e:\duror"
    )
    procs.append(proc)

print(f"Spawned {len(procs)} workers. Monitoring until no step_runs remain...")

import psycopg2

def get_pending_count():
    conn = psycopg2.connect("postgresql://duror:duror_password@localhost:5432/duror")
    try:
        cur = conn.cursor()
        cur.execute("SELECT status, COUNT(*) FROM workflow_runs GROUP BY status")
        rows = {r[0]: r[1] for r in cur.fetchall()}
        return rows
    finally:
        conn.close()

start = time.time()
try:
    while True:
        time.sleep(15)
        rows = get_pending_count()
        completed = rows.get('completed', 0)
        running = rows.get('running', 0)
        elapsed = time.time() - start
        print(f"  [{elapsed:.0f}s] completed={completed} running={running}", flush=True)
        
        # Check for dead workers and respawn
        for i, proc in enumerate(procs):
            if proc.poll() is not None:
                env = BASE_ENV.copy()
                procs[i] = subprocess.Popen(
                    [PYTHON_EXE, "-u", WORKER_SCRIPT, "--poll-interval", "0.05", "--worker-id", f"extra-worker-{i}r"],
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    cwd=r"e:\duror"
                )
        
        if running == 0 and completed > 0:
            print("All workflows completed!")
            break
            
finally:
    print("Terminating extra workers...")
    for proc in procs:
        try:
            proc.terminate()
        except Exception:
            pass
    print("Done.")
