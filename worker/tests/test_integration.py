"""
Duror Integration Tests — Full Suite
=====================================
Covers:
  1. Idempotency key format enforcement
  2. Outbox: DB row committed BEFORE external HTTP call fires
  3. Outbox: external idempotency key embedded in message payload
  4. Mock HTTP server captures request with X-Idempotency-Key header
  5. Outbox runner delivers with idempotency header, marks row 'delivered'
  6. Worker crash recovery: stale step resumes without re-running completed step
  7. Jaeger API health + trace pipeline smoke test

Run:
    cd e:/duror/worker
    $env:DATABASE_URL="postgresql://duror:duror_password@localhost:5432/duror"
    $env:REDIS_URL="redis://localhost:6379"
    .venv/Scripts/pytest tests/test_integration.py -v --tb=short
"""

import os
import time
import uuid
import json
import socket
import threading
import urllib.request
import urllib.error
import pytest
import psycopg2
import psycopg2.extras
from http.server import HTTPServer, BaseHTTPRequestHandler

DB_URL    = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
TENANT_ID = "00000000-0000-0000-0000-000000000001"


def _find_free_port() -> int:
    """Find an available TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


MOCK_PORT = _find_free_port()


# ── DB helpers ──────────────────────────────────────────────────────────────

def _conn():
    c = psycopg2.connect(DB_URL)
    c.autocommit = False
    return c


def _insert_workflow_run(conn, wf_id):
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO workflow_runs
                (id, tenant_id, workflow_name, workflow_version,
                 status, input_payload, current_step_index)
            VALUES (%s, %s, 'test_workflow', '1.0.0', 'running', %s, 0)
            ON CONFLICT (id) DO NOTHING;
        """, (wf_id, TENANT_ID,
              psycopg2.extras.Json({"text": "test input", "customer_id": "cust_test"})))
    conn.commit()


def _insert_step_run(conn, sr_id, wf_id, step_name, step_index,
                     step_type="tool_step", status="pending", input_payload=None):
    if input_payload is None:
        input_payload = {
            "tool_identifier": "file_write",
            "arguments": {
                "path": f"e:/duror/worker/tmp_{step_name}.txt",
                "content": f"content of {step_name}"
            },
            "next_step": ""
        }
    idem_key = f"{wf_id}:{step_name}:1"
    retry_policy = {
        "max_attempts": 3,
        "initial_interval_seconds": 1,
        "backoff_rate": 2,
        "max_interval_seconds": 10
    }
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO step_runs
                (id, workflow_run_id, tenant_id, step_name, step_type, step_index,
                 idempotency_key, status, input_payload, retry_count, retry_policy)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 0, %s)
            ON CONFLICT (id) DO NOTHING;
        """, (sr_id, wf_id, TENANT_ID, step_name, step_type, step_index,
              idem_key, status,
              psycopg2.extras.Json(input_payload),
              psycopg2.extras.Json(retry_policy)))
    conn.commit()


def _step_status(sr_id: str) -> str | None:
    c = _conn()
    try:
        with c.cursor() as cur:
            cur.execute("SELECT status FROM step_runs WHERE id = %s;", (sr_id,))
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        c.close()


def _outbox_entry(sr_id: str) -> dict | None:
    c = _conn()
    try:
        with c.cursor() as cur:
            cur.execute("""
                SELECT id, status, message_payload, external_idempotency_key
                FROM outbox WHERE step_run_id = %s
                ORDER BY created_at DESC LIMIT 1;
            """, (sr_id,))
            row = cur.fetchone()
            if row:
                return {"id": str(row[0]), "status": row[1],
                        "payload": row[2], "ext_key": row[3]}
            return None
    finally:
        c.close()


def _cleanup(wf_id: str, sr_ids: list[str]):
    """
    Delete test rows respecting FK constraints:
      outbox <-> tool_invocations  (circular)
      checkpoints <- step_runs.checkpoint_id  (step_runs references checkpoints)
      workflow_runs.last_checkpoint_id <- checkpoints  (circular)
    """
    c = _conn()
    try:
        with c.cursor() as cur:
            # Must null workflow_runs.last_checkpoint_id FIRST (before any checkpoint deletes)
            cur.execute(
                "UPDATE workflow_runs SET last_checkpoint_id = NULL WHERE id = %s;",
                (wf_id,)
            )
            for sr_id in sr_ids:
                # Break circular outbox <-> tool_invocations FK
                cur.execute(
                    "UPDATE tool_invocations SET outbox_id = NULL WHERE step_run_id = %s;",
                    (sr_id,)
                )
                cur.execute("DELETE FROM outbox WHERE step_run_id = %s;", (sr_id,))
                cur.execute("DELETE FROM tool_invocations WHERE step_run_id = %s;", (sr_id,))

                # Null step_runs.checkpoint_id so we can delete checkpoints
                cur.execute(
                    "UPDATE step_runs SET checkpoint_id = NULL WHERE id = %s;",
                    (sr_id,)
                )
                cur.execute("DELETE FROM checkpoints WHERE step_run_id = %s;", (sr_id,))
                cur.execute("DELETE FROM step_runs WHERE id = %s;", (sr_id,))

            cur.execute("DELETE FROM checkpoints WHERE workflow_run_id = %s;", (wf_id,))
            cur.execute("DELETE FROM workflow_runs WHERE id = %s;", (wf_id,))
        c.commit()
    finally:
        c.close()


def _remove_files(*paths: str):
    for p in paths:
        try:
            os.remove(p)
        except OSError:
            pass


# ── Mock HTTP server ─────────────────────────────────────────────────────────

class _Capture(BaseHTTPRequestHandler):
    log: list = []

    def _handle(self, method: str):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        _Capture.log.append({
            "method": method,
            "path": self.path,
            "headers": {k.lower(): v for k, v in self.headers.items()},
            "body": body.decode("utf-8", errors="replace"),
            "ts": time.time()
        })
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"status":"ok"}')

    def do_POST(self):   self._handle("POST")
    def do_GET(self):    self._handle("GET")
    def log_message(self, *args): pass   # silence access log


@pytest.fixture(scope="module")
def mock_server():
    _Capture.log.clear()
    srv = HTTPServer(("127.0.0.1", MOCK_PORT), _Capture)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield srv
    srv.shutdown()


# ════════════════════════════════════════════════════════════════════════════
# 1. IDEMPOTENCY KEYS
# ════════════════════════════════════════════════════════════════════════════

class TestIdempotencyKeys:

    def test_key_format_and_roundtrip(self):
        from duror_worker.idempotency import generate_idempotency_key, parse_idempotency_key
        wf_id   = str(uuid.uuid4())
        step    = "classify_refund_request"
        attempt = 2

        key = generate_idempotency_key(wf_id, step, attempt)
        assert key == f"{wf_id}:{step}:{attempt}", f"Unexpected format: {key}"

        r_wf, r_step, r_attempt = parse_idempotency_key(key)
        assert r_wf     == wf_id
        assert r_step    == step
        assert r_attempt == attempt

    def test_invalid_key_raises(self):
        from duror_worker.idempotency import parse_idempotency_key
        with pytest.raises(ValueError, match="Invalid idempotency key"):
            parse_idempotency_key("only_one_segment")

    def test_uuid_wf_id_roundtrip(self):
        from duror_worker.idempotency import generate_idempotency_key, parse_idempotency_key
        wf_id = str(uuid.uuid4())          # contains hyphens, no colons
        key   = generate_idempotency_key(wf_id, "send_email", 1)
        r_wf, r_step, r_attempt = parse_idempotency_key(key)
        assert r_wf     == wf_id
        assert r_step    == "send_email"
        assert r_attempt == 1


# ════════════════════════════════════════════════════════════════════════════
# 2. OUTBOX ORDERING — DB committed BEFORE HTTP
# ════════════════════════════════════════════════════════════════════════════

class TestOutboxOrdering:

    def test_outbox_row_pending_before_http_call(self):
        """
        prepare_outbox() + conn.commit() must durably persist the outbox row
        BEFORE any external tool call is made.
        """
        from duror_worker.outbox import prepare_outbox, complete_outbox

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn  = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "make_http_call", 0,
                             input_payload={
                                 "tool_identifier": "http_post",
                                 "arguments": {"url": f"http://127.0.0.1:{MOCK_PORT}/wh"},
                                 "next_step": ""
                             })

            # ── prepare + COMMIT (before HTTP) ──────────────────────────
            outbox_id, inv_id, ext_key = prepare_outbox(
                conn, sr_id, wf_id,
                "http_post", "side_effecting",
                {"url": f"http://127.0.0.1:{MOCK_PORT}/wh", "json": {"t": 1}},
                sequence_num=1, tenant_id=TENANT_ID
            )
            conn.commit()   # ← outbox row is durable NOW

            # ── verify 'pending' in DB (independent connection) ─────────
            entry = _outbox_entry(sr_id)
            assert entry is not None,            "Outbox row must exist after commit"
            assert entry["status"] == "pending", \
                f"Status should be 'pending' before HTTP, got '{entry['status']}'"

            # ── simulate HTTP result, then complete ──────────────────────
            complete_outbox(conn, outbox_id, inv_id, {"status_code": 200, "body": {"ok": True}})
            conn.commit()

            entry2 = _outbox_entry(sr_id)
            assert entry2["status"] == "delivered", \
                f"Status should be 'delivered' after complete_outbox, got '{entry2['status']}'"

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()

    def test_ext_key_embedded_in_message_payload(self):
        """message_payload JSON must carry external_idempotency_key."""
        from duror_worker.outbox import prepare_outbox

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        conn  = _conn()
        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "key_check_step", 0)

            _, _, ext_key = prepare_outbox(
                conn, sr_id, wf_id,
                "http_post", "side_effecting",
                {"url": f"http://127.0.0.1:{MOCK_PORT}/wh"},
                sequence_num=1, tenant_id=TENANT_ID
            )
            conn.commit()

            # ext_key format:  ext:{wf_id}:{sr_id}:{tool}:{seq}
            assert ext_key.startswith("ext:"), f"Missing 'ext:' prefix: {ext_key}"
            assert wf_id in ext_key
            assert sr_id in ext_key

            entry = _outbox_entry(sr_id)
            assert entry is not None
            payload = entry["payload"]
            assert "external_idempotency_key" in payload, \
                f"external_idempotency_key missing from payload: {payload}"
            assert payload["external_idempotency_key"] == ext_key

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()


# ════════════════════════════════════════════════════════════════════════════
# 3. MOCK HTTP SERVER
# ════════════════════════════════════════════════════════════════════════════

class TestMockHttpServer:

    def test_server_captures_post_with_idempotency_header(self, mock_server):
        import requests
        _Capture.log.clear()
        idem_key = f"ext:{uuid.uuid4()}:step_one:1"

        resp = requests.post(
            f"http://127.0.0.1:{MOCK_PORT}/test-capture",
            json={"event": "payout"},
            headers={"X-Idempotency-Key": idem_key}
        )
        assert resp.status_code == 200
        time.sleep(0.15)

        assert len(_Capture.log) >= 1
        last = _Capture.log[-1]
        assert last["path"] == "/test-capture"
        assert "x-idempotency-key" in last["headers"], \
            f"X-Idempotency-Key not captured: {last['headers']}"
        assert last["headers"]["x-idempotency-key"] == idem_key


# ════════════════════════════════════════════════════════════════════════════
# 4. OUTBOX RUNNER END-TO-END
# ════════════════════════════════════════════════════════════════════════════

class TestOutboxRunnerDelivery:

    def test_runner_delivers_http_with_idempotency_header(self, mock_server):
        """
        Full cycle:
          1. Insert pending outbox entry for http_post → mock server
          2. Commit (outbox row is pending)
          3. Run OutboxRunner.process_pending()
          4. Verify mock server received X-Idempotency-Key header
          5. Verify outbox row status = 'delivered'
        """
        from duror_worker.outbox import prepare_outbox, OutboxRunner
        from duror_worker.tools.registry import tool_registry

        wf_id = str(uuid.uuid4())
        sr_id = str(uuid.uuid4())
        _Capture.log.clear()
        conn = _conn()

        try:
            _insert_workflow_run(conn, wf_id)
            _insert_step_run(conn, sr_id, wf_id, "outbox_http_step", 0)

            outbox_id, inv_id, ext_key = prepare_outbox(
                conn, sr_id, wf_id,
                "http_post", "side_effecting",
                {
                    "url": f"http://127.0.0.1:{MOCK_PORT}/outbox-delivery",
                    "json": {"event": "payout_processed", "customer_id": "cust_test"}
                },
                sequence_num=1, tenant_id=TENANT_ID
            )
            conn.commit()   # ✅ committed BEFORE http call

            # Confirm pending
            e0 = _outbox_entry(sr_id)
            assert e0 is not None and e0["status"] == "pending"

            # Fire outbox runner
            runner = OutboxRunner(db_url=DB_URL, registry=tool_registry)
            processed = runner.process_pending()
            assert processed >= 1, f"Expected ≥1 processed, got {processed}"

            time.sleep(0.3)

            # Check mock server received request
            calls = [r for r in _Capture.log if "/outbox-delivery" in r.get("path", "")]
            assert len(calls) >= 1, \
                f"Mock server should have received delivery. Full log: {_Capture.log}"

            last_call = calls[-1]
            assert "x-idempotency-key" in last_call["headers"], \
                f"X-Idempotency-Key missing: {last_call['headers']}"
            assert ext_key in last_call["headers"]["x-idempotency-key"], \
                f"Expected key {ext_key!r} in header, got: {last_call['headers']}"

            # Outbox row delivered
            e1 = _outbox_entry(sr_id)
            assert e1 is not None
            assert e1["status"] == "delivered", \
                f"Expected 'delivered', got '{e1['status']}'"

        finally:
            _cleanup(wf_id, [sr_id])
            conn.close()


# ════════════════════════════════════════════════════════════════════════════
# 5. WORKER CRASH RECOVERY
# ════════════════════════════════════════════════════════════════════════════

class TestWorkerCrashRecovery:
    """
    Scenario
    ─────────
    • step_one  → completed normally (Worker A), checkpoint written.
    • step_two  → in_progress with stale claimed_at (simulates crash of Worker A).
    • Worker B picks up step_two via poll loop → claim_status = 'resumed'.
    • Worker B completes step_two.

    Assertions
    ──────────
    • step_one is still 'completed' (not re-executed).
    • Two checkpoints exist (one per step).
    • step_two checkpoint sequence_num > step_one checkpoint sequence_num.
    • step_three remains 'pending' (not yet run).
    """

    def test_stale_step_resumed_and_prior_checkpoint_preserved(self):
        from duror_worker.executor import WorkflowExecutor
        from duror_worker.checkpoint import get_last_checkpoint

        wf_id  = str(uuid.uuid4())
        sr1_id = str(uuid.uuid4())
        sr2_id = str(uuid.uuid4())
        sr3_id = str(uuid.uuid4())

        conn = _conn()
        try:
            _insert_workflow_run(conn, wf_id)

            _insert_step_run(conn, sr1_id, wf_id, "step_one", 0,
                             input_payload={
                                 "tool_identifier": "file_write",
                                 "arguments": {
                                     "path": "e:/duror/worker/tmp_crash_step1.txt",
                                     "content": "step1 done"
                                 },
                                 "next_step": "step_two"
                             })

            # step_two starts in_progress to simulate a running worker that crashed
            _insert_step_run(conn, sr2_id, wf_id, "step_two", 1,
                             status="in_progress",
                             input_payload={
                                 "tool_identifier": "file_write",
                                 "arguments": {
                                     "path": "e:/duror/worker/tmp_crash_step2.txt",
                                     "content": "step2 done"
                                 },
                                 "next_step": "step_three"
                             })

            _insert_step_run(conn, sr3_id, wf_id, "step_three", 2,
                             input_payload={
                                 "tool_identifier": "file_write",
                                 "arguments": {
                                     "path": "e:/duror/worker/tmp_crash_step3.txt",
                                     "content": "step3 done"
                                 },
                                 "next_step": ""
                             })

            # Simulate crash: backdate step_two's claimed_at by 60 s
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE step_runs
                    SET claimed_at         = NOW() - INTERVAL '60 seconds',
                        worker_id          = 'crashed-worker',
                        worker_instance_id = 'crashed-instance'
                    WHERE id = %s;
                """, (sr2_id,))
            conn.commit()

            # ── Worker A: complete step_one ────────────────────────────
            executor_a = WorkflowExecutor(
                db_url=DB_URL, redis_url=REDIS_URL,
                worker_id="worker-A", worker_instance_id="inst-A",
                heartbeat_timeout_seconds=30
            )
            res1 = executor_a.run_step_run(sr1_id)
            assert res1["status"] == "completed", f"Step 1 failed: {res1}"

            # Verify checkpoint from step_one
            chk_c = _conn()
            try:
                cp1 = get_last_checkpoint(chk_c, wf_id)
                assert cp1 is not None,          "Checkpoint must exist after step_one"
                assert cp1["step_run_id"] == sr1_id, \
                    f"Checkpoint should point to sr1_id, got {cp1['step_run_id']}"
                seq1 = cp1["sequence_num"]
            finally:
                chk_c.close()

            # ── Worker B: pick up stale step_two via run_step_run ──────
            # run_step_run internally calls claim_step_run which will detect
            # the stale claimed_at (60 s old) and return 'resumed'.
            # We must NOT pre-call claim_step_run separately, otherwise the
            # claimed_at would be refreshed and the step would appear 'running'.
            executor_b = WorkflowExecutor(
                db_url=DB_URL, redis_url=REDIS_URL,
                worker_id="worker-B", worker_instance_id="inst-B",
                heartbeat_timeout_seconds=30
            )

            # Verify the step is still stale from outside before running
            stale_c = _conn()
            try:
                with stale_c.cursor() as cur:
                    cur.execute("""
                        SELECT worker_id, status,
                               EXTRACT(EPOCH FROM (NOW() - claimed_at)) AS age_secs
                        FROM step_runs WHERE id = %s;
                    """, (sr2_id,))
                    row = cur.fetchone()
                assert row is not None
                assert row[1] == "in_progress", f"step_two should be in_progress, got {row[1]}"
                assert float(row[2]) > 30, \
                    f"claimed_at should be stale (>30s), got {row[2]:.1f}s"
                assert row[0] == "crashed-worker", \
                    f"worker_id should still be crashed-worker, got {row[0]}"
            finally:
                stale_c.close()

            # Now run — the internal claim detects staleness and resumes
            res2 = executor_b.run_step_run(sr2_id)
            assert res2["status"] == "completed", \
                f"Step_two recovery should complete, got: {res2}"

            # ── Verify invariants ──────────────────────────────────────
            ver_c = _conn()
            try:
                # Latest checkpoint belongs to step_two
                cp2 = get_last_checkpoint(ver_c, wf_id)
                assert cp2 is not None
                assert cp2["step_run_id"] == sr2_id, \
                    f"Latest checkpoint should be sr2_id, got {cp2['step_run_id']}"
                assert cp2["sequence_num"] > seq1, \
                    f"step_two checkpoint seq ({cp2['sequence_num']}) must exceed step_one ({seq1})"

                # Both checkpoints exist
                with ver_c.cursor() as cur:
                    cur.execute("""
                        SELECT COUNT(*) FROM checkpoints WHERE workflow_run_id = %s;
                    """, (wf_id,))
                    count = cur.fetchone()[0]
                assert count >= 2, f"Expected ≥2 checkpoints, found {count}"

                # DB statuses
                with ver_c.cursor() as cur:
                    cur.execute("""
                        SELECT step_name, status FROM step_runs
                        WHERE workflow_run_id = %s ORDER BY step_index;
                    """, (wf_id,))
                    rows = {r[0]: r[1] for r in cur.fetchall()}

                assert rows["step_one"]   == "completed", \
                    f"step_one must still be 'completed' after recovery: {rows}"
                assert rows["step_two"]   == "completed", \
                    f"step_two must be 'completed' after recovery: {rows}"
                assert rows["step_three"] == "pending", \
                    f"step_three must remain 'pending': {rows}"
            finally:
                ver_c.close()

        finally:
            _remove_files(
                "e:/duror/worker/tmp_crash_step1.txt",
                "e:/duror/worker/tmp_crash_step2.txt",
                "e:/duror/worker/tmp_crash_step3.txt",
            )
            _cleanup(wf_id, [sr1_id, sr2_id, sr3_id])
            conn.close()


# ════════════════════════════════════════════════════════════════════════════
# 6. JAEGER API
# ════════════════════════════════════════════════════════════════════════════

class TestJaegerAPI:

    def _jaeger_get(self, path: str, timeout: int = 5) -> dict:
        url = f"http://localhost:16686{path}"
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return json.loads(r.read())

    def test_jaeger_services_endpoint_responds(self):
        """Jaeger /api/services must respond with a well-formed JSON object."""
        try:
            body = self._jaeger_get("/api/services")
        except Exception as e:
            pytest.skip(f"Jaeger not reachable: {e}")

        assert "data" in body, f"Expected 'data' key in response: {body}"
        # data is null when no traces ingested yet — that's fine at startup
        assert body.get("errors") is None, f"Jaeger returned errors: {body.get('errors')}"

    def test_otel_span_exported_and_jaeger_api_stays_healthy(self):
        """
        Emit a real OTLP span, force-flush to the OTel Collector,
        then confirm Jaeger /api/services is still reachable.
        Full trace search is async (batch processor) so we just assert
        the pipeline is live rather than searching for the specific span.
        """
        try:
            from opentelemetry import trace as otel_trace
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.trace.export import SimpleSpanProcessor
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
            from opentelemetry.sdk.resources import Resource
        except ImportError as e:
            pytest.skip(f"OpenTelemetry SDK not available: {e}")

        provider = TracerProvider(
            resource=Resource.create({"service.name": "duror-integration-test"})
        )
        exporter = OTLPSpanExporter(endpoint="http://localhost:4317", insecure=True)
        provider.add_span_processor(SimpleSpanProcessor(exporter))

        run_id = uuid.uuid4().hex[:8]
        tracer = provider.get_tracer("duror.integration.test")
        with tracer.start_as_current_span(f"integration-test-{run_id}") as span:
            span.set_attribute("test.run_id", run_id)
            span.set_attribute("test.env", "integration")

        provider.force_flush(timeout_millis=5000)
        time.sleep(3)   # Allow Jaeger async ingest

        try:
            body = self._jaeger_get("/api/services")
        except urllib.error.URLError as e:
            pytest.fail(f"Jaeger API unreachable after trace export: {e}")

        # API must still be well-formed (data may be list or None if batch not yet flushed)
        assert "data" in body
        assert body.get("errors") is None

        # Attempt to find the test service — informational only (async so may not appear yet)
        services = body.get("data") or []
        print(f"\n[Jaeger] Services after trace export: {services}")

    def test_jaeger_traces_endpoint_queryable(self):
        """Jaeger /api/traces endpoint must be reachable."""
        try:
            # Querying for a service that likely doesn't exist yet is fine;
            # Jaeger returns empty data, not an error.
            body = self._jaeger_get("/api/services")
            services = body.get("data") or []
        except Exception as e:
            pytest.skip(f"Jaeger not reachable: {e}")

        if services:
            # Query traces for the first known service as a real check
            svc = services[0]
            try:
                traces_body = self._jaeger_get(
                    f"/api/traces?service={urllib.request.quote(svc)}&limit=5"
                )
                assert "data" in traces_body, f"Traces response malformed: {traces_body}"
            except Exception as e:
                pytest.fail(f"Jaeger /api/traces failed for service '{svc}': {e}")
        else:
            # No services yet — just confirm the endpoint exists
            pytest.skip("No services in Jaeger yet (traces not ingested); endpoint is reachable")
