"""
Duror Retry Engine Tests
========================
Tests for per-step exponential backoff retry logic.

Run:
    cd e:/duror/worker
    .venv/Scripts/pytest tests/test_retry_engine.py -v --tb=short
"""

import os
import uuid
import datetime
import pytest
import psycopg2
import psycopg2.extras

DB_URL    = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
TENANT_ID = "00000000-0000-0000-0000-000000000001"


def _conn():
    c = psycopg2.connect(DB_URL)
    c.autocommit = False
    return c


def _insert_workflow_run(conn, wf_id, status="running"):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO workflow_runs
                (id, tenant_id, workflow_name, workflow_version, status, input_payload, current_step_index)
            VALUES (%s, %s, 'retry_test_workflow', '1.0.0', %s, %s, 0)
            ON CONFLICT (id) DO NOTHING;
        """, (wf_id, TENANT_ID, status,
              psycopg2.extras.Json({"text": "retry test input"})))
    conn.commit()


def _insert_step_run(conn, sr_id, wf_id, step_name, step_index,
                     status="pending", retry_count=0, retry_policy=None,
                     input_payload=None):
    if retry_policy is None:
        retry_policy = {
            "max_attempts": 3,
            "initial_interval_seconds": 1,
            "backoff_rate": 2.0,
            "max_interval_seconds": 30,
            "retryable_errors": ["LLMRateLimitError", "ToolTimeoutError"],
            "non_retryable_errors": ["InvalidStepInputError", "CostCeilingExceededError"]
        }
    if input_payload is None:
        input_payload = {
            "tool_identifier": "file_write",
            "arguments": {"path": f"e:/duror/worker/tmp_retry_{step_name}.txt", "content": "ok"},
            "next_step": ""
        }
    idem_key = f"{wf_id}:{step_name}:{retry_count + 1}"
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO step_runs
                (id, workflow_run_id, tenant_id, step_name, step_type, step_index,
                 idempotency_key, status, input_payload, retry_count, retry_policy)
            VALUES (%s, %s, %s, %s, 'tool_step', %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING;
        """, (sr_id, wf_id, TENANT_ID, step_name, step_index,
              idem_key, status,
              psycopg2.extras.Json(input_payload),
              retry_count,
              psycopg2.extras.Json(retry_policy)))
    conn.commit()


def _cleanup(wf_id, sr_ids):
    c = _conn()
    try:
        with c.cursor() as cur:
            cur.execute("UPDATE workflow_runs SET last_checkpoint_id = NULL WHERE id = %s;", (wf_id,))
            for sr_id in sr_ids:
                cur.execute("UPDATE tool_invocations SET outbox_id = NULL WHERE step_run_id = %s;", (sr_id,))
                cur.execute("DELETE FROM outbox WHERE step_run_id = %s;", (sr_id,))
                cur.execute("DELETE FROM tool_invocations WHERE step_run_id = %s;", (sr_id,))
                cur.execute("UPDATE step_runs SET checkpoint_id = NULL WHERE id = %s;", (sr_id,))
                cur.execute("DELETE FROM checkpoints WHERE step_run_id = %s;", (sr_id,))
                cur.execute("DELETE FROM step_runs WHERE id = %s;", (sr_id,))
            cur.execute("DELETE FROM checkpoints WHERE workflow_run_id = %s;", (wf_id,))
            cur.execute("DELETE FROM workflow_runs WHERE id = %s;", (wf_id,))
        c.commit()
    finally:
        c.close()


# ─────────────────────────────────────────────────────────────────────────────
# Tests for _is_retryable_error()
# ─────────────────────────────────────────────────────────────────────────────

class TestIsRetryableError:
    """Unit tests for the _is_retryable_error() helper function."""

    def test_retryable_error_in_retryable_list(self):
        from duror_worker.executor import _is_retryable_error
        from duror_worker.exceptions import LLMRateLimitError

        policy = {
            "retryable_errors": ["LLMRateLimitError"],
            "non_retryable_errors": ["InvalidStepInputError"]
        }
        assert _is_retryable_error(LLMRateLimitError("rate limited"), policy) is True

    def test_non_retryable_error_blocks_retry(self):
        from duror_worker.executor import _is_retryable_error
        from duror_worker.exceptions import InvalidStepInputError

        policy = {
            "retryable_errors": ["LLMRateLimitError"],
            "non_retryable_errors": ["InvalidStepInputError"]
        }
        assert _is_retryable_error(InvalidStepInputError("bad input"), policy) is False

    def test_error_not_in_either_list_defaults_retryable(self):
        from duror_worker.executor import _is_retryable_error

        policy = {}  # No lists defined
        assert _is_retryable_error(RuntimeError("unknown"), policy) is True

    def test_error_not_in_retryable_list_non_retryable(self):
        from duror_worker.executor import _is_retryable_error

        policy = {"retryable_errors": ["LLMRateLimitError"]}  # explicit list, unknown error not in it
        assert _is_retryable_error(RuntimeError("something else"), policy) is False

    def test_non_retryable_takes_precedence_over_retryable(self):
        """If an error appears in both lists (misconfiguration), non_retryable wins."""
        from duror_worker.executor import _is_retryable_error
        from duror_worker.exceptions import LLMRateLimitError

        policy = {
            "retryable_errors": ["LLMRateLimitError"],
            "non_retryable_errors": ["LLMRateLimitError"]  # appears in both
        }
        assert _is_retryable_error(LLMRateLimitError("rate limited"), policy) is False


# ─────────────────────────────────────────────────────────────────────────────
# Tests for handle_step_failure()
# ─────────────────────────────────────────────────────────────────────────────

class TestHandleStepFailure:
    """Tests for WorkflowExecutor.handle_step_failure()."""

    def test_retryable_error_sets_failed_status_returns_true(self):
        """Retryable error with attempts remaining: status='failed', returns True."""
        from duror_worker.executor import WorkflowExecutor
        from duror_worker.exceptions import LLMRateLimitError

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "retry_step", 0, retry_count=0)

            executor = WorkflowExecutor(db_url=DB_URL)
            step_data = {
                "workflow_run_id": wf_id,
                "step_name": "retry_step",
                "retry_count": 0,
                "retry_policy": {
                    "max_attempts": 3,
                    "retryable_errors": ["LLMRateLimitError"],
                    "non_retryable_errors": []
                }
            }

            can_retry = executor.handle_step_failure(
                conn, sr_id, LLMRateLimitError("rate limit"), step_data
            )
            conn.commit()

            assert can_retry is True

            # Verify status is 'failed' (not 'pending')
            with conn.cursor() as cur:
                cur.execute("SELECT status, error_type FROM step_runs WHERE id = %s;", (sr_id,))
                row = cur.fetchone()
            assert row[0] == "failed", f"Expected 'failed', got '{row[0]}'"
            assert row[1] == "LLMRateLimitError"

            # Workflow should NOT be failed yet (orchestrator will decide)
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM workflow_runs WHERE id = %s;", (wf_id,))
                wf_status = cur.fetchone()[0]
            assert wf_status != "failed", "Workflow should not be failed yet when retries remain"

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()

    def test_non_retryable_error_hard_fails_workflow(self):
        """Non-retryable error: status='failed', workflow='failed', returns False."""
        from duror_worker.executor import WorkflowExecutor
        from duror_worker.exceptions import InvalidStepInputError

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "bad_input_step", 0, retry_count=0)

            executor = WorkflowExecutor(db_url=DB_URL)
            step_data = {
                "workflow_run_id": wf_id,
                "step_name": "bad_input_step",
                "retry_count": 0,
                "retry_policy": {
                    "max_attempts": 3,
                    "retryable_errors": ["LLMRateLimitError"],
                    "non_retryable_errors": ["InvalidStepInputError"]
                }
            }

            can_retry = executor.handle_step_failure(
                conn, sr_id, InvalidStepInputError("bad schema"), step_data
            )
            conn.commit()

            assert can_retry is False

            with conn.cursor() as cur:
                cur.execute("SELECT status FROM workflow_runs WHERE id = %s;", (wf_id,))
                wf_status = cur.fetchone()[0]
            assert wf_status == "failed", f"Workflow should be 'failed', got '{wf_status}'"

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()

    def test_max_attempts_reached_hard_fails(self):
        """When attempt == max_attempts, hard fail even for retryable error."""
        from duror_worker.executor import WorkflowExecutor
        from duror_worker.exceptions import LLMRateLimitError

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            # retry_count=2, max_attempts=3 → attempt 3 == max_attempts → HARD_FAIL
            _insert_step_run(conn, sr_id, wf_id, "max_retry_step", 0, retry_count=2)

            executor = WorkflowExecutor(db_url=DB_URL)
            step_data = {
                "workflow_run_id": wf_id,
                "step_name": "max_retry_step",
                "retry_count": 2,
                "retry_policy": {
                    "max_attempts": 3,
                    "retryable_errors": ["LLMRateLimitError"],
                    "non_retryable_errors": []
                }
            }

            can_retry = executor.handle_step_failure(
                conn, sr_id, LLMRateLimitError("still rate limited"), step_data
            )
            conn.commit()

            assert can_retry is False

            with conn.cursor() as cur:
                cur.execute("SELECT status FROM workflow_runs WHERE id = %s;", (wf_id,))
                wf_status = cur.fetchone()[0]
            assert wf_status == "failed"

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()


# ─────────────────────────────────────────────────────────────────────────────
# Tests for HeartbeatThread last_heartbeat_at
# ─────────────────────────────────────────────────────────────────────────────

class TestHeartbeatHardening:
    """Verify heartbeat updates last_heartbeat_at column."""

    def test_heartbeat_updates_last_heartbeat_at(self):
        """HeartbeatThread must update last_heartbeat_at during execution."""
        import time
        from duror_worker.executor import HeartbeatThread

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "heartbeat_test_step", 0,
                             status="in_progress")
            # Set worker_id/instance so heartbeat can find the row
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE step_runs SET worker_id='test-worker', worker_instance_id='test-inst'
                    WHERE id = %s;
                """, (sr_id,))
            conn.commit()

            hb = HeartbeatThread(
                db_url=DB_URL,
                redis_url=None,
                step_run_id=sr_id,
                worker_id="test-worker",
                worker_instance_id="test-inst",
                interval_seconds=0.5  # fast for test
            )
            hb.start()
            time.sleep(1.5)  # wait for at least 2 heartbeat ticks
            hb.stop()
            hb.join(timeout=2)

            # Verify last_heartbeat_at was set
            check = _conn()
            try:
                with check.cursor() as cur:
                    cur.execute(
                        "SELECT last_heartbeat_at FROM step_runs WHERE id = %s;", (sr_id,)
                    )
                    hb_at = cur.fetchone()[0]
                assert hb_at is not None, "last_heartbeat_at must be set by HeartbeatThread"
            finally:
                check.close()

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()
