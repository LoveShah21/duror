import psycopg2
import psycopg2.extras
from typing import Dict, Any, Tuple, Optional
import time
import logging

logger = logging.getLogger(__name__)

def prepare_outbox(
    conn,
    step_run_id: str,
    workflow_run_id: str,
    tool_name: str,
    tool_classification: str,
    input_params: Dict[str, Any],
    sequence_num: int,
    tenant_id: str = "00000000-0000-0000-0000-000000000001"
) -> Tuple[str, str, str]:
    """
    Inserts a tool invocation and outbox entry in a single transaction.
    Returns: (outbox_id, invocation_id, external_idempotency_key)
    """
    external_key = f"ext:{workflow_run_id}:{step_run_id}:{tool_name}:{sequence_num}"
    
    with conn.cursor() as cur:
        # Check if tool invocation already exists
        cur.execute("""
            SELECT id, outbox_id FROM tool_invocations
            WHERE tool_idempotency_key = %s;
        """, (external_key,))
        row = cur.fetchone()
        if row:
            invocation_id, outbox_id = row
            if outbox_id:
                cur.execute("SELECT id FROM outbox WHERE id = %s;", (outbox_id,))
                if cur.fetchone():
                    logger.info(f"Reusing existing outbox row {outbox_id} and tool invocation {invocation_id} for key {external_key}")
                    return outbox_id, invocation_id, external_key

            cur.execute("SELECT id FROM outbox WHERE tool_invocation_id = %s;", (invocation_id,))
            outbox_row = cur.fetchone()
            if outbox_row:
                outbox_id = outbox_row[0]
            else:
                cur.execute("""
                    INSERT INTO outbox (
                        tool_invocation_id, step_run_id, workflow_run_id,
                        message_type, message_payload, status,
                        external_idempotency_key, sequence_num, tenant_id
                    ) VALUES (%s, %s, %s, %s, %s, 'pending', %s, %s, %s)
                    RETURNING id;
                """, (
                    invocation_id,
                    step_run_id,
                    workflow_run_id,
                    "tool_call",
                    psycopg2.extras.Json({
                        "tool_name": tool_name,
                        "input_params": input_params,
                        "external_idempotency_key": external_key
                    }),
                    external_key,
                    sequence_num,
                    tenant_id
                ))
                outbox_id = cur.fetchone()[0]

            cur.execute("""
                UPDATE tool_invocations
                SET outbox_id = %s
                WHERE id = %s;
            """, (outbox_id, invocation_id))
            logger.info(f"Linked existing tool invocation {invocation_id} to outbox row {outbox_id} for key {external_key}")
            return outbox_id, invocation_id, external_key

        # 1. Insert tool invocation
        cur.execute("""
            INSERT INTO tool_invocations (
                step_run_id, tool_idempotency_key, tool_name, tool_classification,
                input_params, status, tenant_id
            ) VALUES (%s, %s, %s, %s, %s, 'pending', %s)
            RETURNING id;
        """, (
            step_run_id,
            external_key,
            tool_name,
            tool_classification,
            psycopg2.extras.Json(input_params),
            tenant_id
        ))
        invocation_id = cur.fetchone()[0]

        # 2. Insert outbox row
        cur.execute("""
            INSERT INTO outbox (
                tool_invocation_id, step_run_id, workflow_run_id,
                message_type, message_payload, status,
                external_idempotency_key, sequence_num, tenant_id
            ) VALUES (%s, %s, %s, %s, %s, 'pending', %s, %s, %s)
            RETURNING id;
        """, (
            invocation_id,
            step_run_id,
            workflow_run_id,
            "tool_call",
            psycopg2.extras.Json({
                "tool_name": tool_name,
                "input_params": input_params,
                "external_idempotency_key": external_key
            }),
            external_key,
            sequence_num,
            tenant_id
        ))
        outbox_id = cur.fetchone()[0]
        
        # Link outbox_id back to tool_invocations
        cur.execute("""
            UPDATE tool_invocations
            SET outbox_id = %s
            WHERE id = %s;
        """, (outbox_id, invocation_id))
        
    return outbox_id, invocation_id, external_key

def complete_outbox(conn, outbox_id: str, invocation_id: str, output_payload: Dict[str, Any]):
    """
    Marks an outbox message and its corresponding tool invocation as completed/delivered.
    """
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE outbox
            SET status = 'delivered', delivered_at = NOW(), published_at = NOW()
            WHERE id = %s;
        """, (outbox_id,))
        
        cur.execute("""
            UPDATE tool_invocations
            SET status = 'completed', output_payload = %s, completed_at = NOW()
            WHERE id = %s;
        """, (psycopg2.extras.Json(output_payload), invocation_id))

def fail_outbox(conn, outbox_id: str, invocation_id: str, error_message: str):
    """
    Records a failure on the outbox message and tool invocation.
    """
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE outbox
            SET status = 'failed', delivery_attempts = delivery_attempts + 1, last_error = %s
            WHERE id = %s;
        """, (error_message, outbox_id))
        
        cur.execute("""
            UPDATE tool_invocations
            SET status = 'failed', error_message = %s
            WHERE id = %s;
        """, (error_message, invocation_id))


class OutboxRunner:
    """
    Pulls pending/failed outbox rows and processes them in the background.
    After max_attempts failed deliveries, transitions to 'dead_lettered'.
    """
    def __init__(self, db_url: str, registry, max_attempts: int = 5):
        self.db_url = db_url
        self.registry = registry
        self.max_attempts = max_attempts

    def process_pending(self) -> int:
        """
        Scan and execute pending outbox records. Returns number of processed records.
        """

        conn = psycopg2.connect(self.db_url)
        try:
            conn.autocommit = False
            with conn.cursor() as cur:
                # Select pending/failed outbox rows (below max_attempts) to process
                # Also fetch workflow_name and step_name for metric labels via joins
                cur.execute("""
                    SELECT
                        o.id,
                        o.tool_invocation_id,
                        o.step_run_id,
                        o.workflow_run_id,
                        o.message_payload,
                        o.external_idempotency_key,
                        o.delivery_attempts,
                        COALESCE(wr.workflow_name, 'unknown') AS workflow_name,
                        COALESCE(sr.step_name, 'unknown') AS step_name,
                        o.tenant_id
                    FROM outbox o
                    LEFT JOIN workflow_runs wr ON wr.id = o.workflow_run_id
                    LEFT JOIN step_runs sr ON sr.id = o.step_run_id
                    WHERE o.status IN ('pending', 'failed')
                      AND o.delivery_attempts < %s
                    ORDER BY o.created_at
                    LIMIT 50
                    FOR UPDATE OF o SKIP LOCKED;
                """, (self.max_attempts,))

                rows = cur.fetchall()
                if not rows:
                    return 0

                processed_count = 0
                for row in rows:
                    (outbox_id, invocation_id, step_run_id, workflow_run_id,
                     payload, ext_key, attempts, workflow_name, step_name, tenant_id) = row

                    tool_name = payload.get("tool_name")
                    input_params = dict(payload.get("input_params", {}))

                    # Increment delivery attempt count atomically
                    cur.execute("""
                        UPDATE outbox
                        SET delivery_attempts = delivery_attempts + 1
                        WHERE id = %s;
                    """, (outbox_id,))
                    conn.commit()

                    # Add idempotency key header for HTTP tools
                    if tool_name in ("http_post", "http_get"):
                        headers = input_params.get("headers", {}) or {}
                        headers["X-Idempotency-Key"] = ext_key
                        input_params["headers"] = headers

                    try:
                        logger.info(f"Outbox processing tool {tool_name} for outbox_id {outbox_id} (attempt {attempts + 1})")
                        result = self.registry.execute(tool_name, **input_params)

                        if isinstance(result, dict) and "error" in result:
                            raise Exception(result["error"])

                        # Success: mark delivered
                        complete_outbox(conn, outbox_id, invocation_id, result)
                        conn.commit()
                        processed_count += 1

                    except Exception as e:
                        logger.error(f"Outbox delivery failed for {outbox_id} (attempt {attempts + 1}): {e}")

                        new_attempts = attempts + 1
                        if new_attempts >= self.max_attempts:
                            # Dead-letter: exceeded max delivery attempts
                            logger.warning(
                                f"Outbox message {outbox_id} dead-lettered after "
                                f"{new_attempts} failed attempts (tool={tool_name})"
                            )
                            with conn.cursor() as dead_cur:
                                dead_cur.execute("""
                                    UPDATE outbox
                                    SET status = 'dead_lettered',
                                        last_error = %s
                                    WHERE id = %s;
                                """, (str(e), outbox_id))
                                dead_cur.execute("""
                                    UPDATE tool_invocations
                                    SET status = 'failed',
                                        error_message = %s
                                    WHERE id = %s;
                                """, (str(e), invocation_id))
                            conn.commit()

                            # Emit Prometheus dead-letter counter
                            try:
                                from duror_worker.metrics import OUTBOX_DEAD_LETTERS
                                OUTBOX_DEAD_LETTERS.labels(
                                    workflow_name=workflow_name,
                                    tool_name=tool_name or 'unknown',
                                    tenant_id=tenant_id
                                ).inc()
                            except Exception as met_err:
                                logger.warning(f"Failed to record dead-letter metric: {met_err}")
                        else:
                            # Not yet at max: mark failed for next retry cycle
                            fail_outbox(conn, outbox_id, invocation_id, str(e))
                            conn.commit()

                return processed_count
        finally:
            conn.close()
