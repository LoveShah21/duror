import psycopg2
import psycopg2.extras
from typing import Dict, Any, Optional

def save_atomic_checkpoint(
    conn,
    checkpoint: Dict[str, Any],
    step_run_id: str,
    workflow_run_id: str,
    step_output: Dict[str, Any],
    next_step_index: int,
    tenant_id: str = "00000000-0000-0000-0000-000000000001"
) -> str:
    """
    Saves a checkpoint, advances the workflow run pointer, and marks the step run complete.
    All operations must happen in a SINGLE transaction block. The caller is expected to
    commit the transaction, or rollback in case this function throws an exception.
    """
    with conn.cursor() as cur:
        # 1. Insert checkpoint
        cur.execute("""
            INSERT INTO checkpoints (
                workflow_run_id, step_run_id, memory_summary, memory_variables,
                pending_tool_results, recent_messages, pending_step_ids, next_step_name,
                checkpoint_reason, sequence_num, tenant_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING id;
        """, (
            workflow_run_id,
            step_run_id,
            checkpoint.get("memory_summary", ""),
            psycopg2.extras.Json(checkpoint.get("memory_variables", {})),
            psycopg2.extras.Json(checkpoint.get("pending_tool_results", {})),
            psycopg2.extras.Json(checkpoint.get("recent_messages", [])),
            checkpoint.get("pending_step_ids", []),
            checkpoint.get("next_step_name", ""),
            checkpoint.get("checkpoint_reason", "boundary"),
            checkpoint.get("sequence_num", 0),
            tenant_id
        ))
        checkpoint_id = cur.fetchone()[0]

        # 2. Advance workflow pointer
        cur.execute("""
            UPDATE workflow_runs
            SET current_step_index = %s,
                last_checkpoint_id = %s,
                updated_at = NOW()
            WHERE id = %s;
        """, (next_step_index, checkpoint_id, workflow_run_id))

        # 3. Mark step complete
        cur.execute("""
            UPDATE step_runs
            SET status = 'completed',
                output_payload = %s,
                checkpoint_id = %s,
                completed_at = NOW()
            WHERE id = %s;
        """, (psycopg2.extras.Json(step_output), checkpoint_id, step_run_id))
        
        return checkpoint_id

def get_last_checkpoint(conn, workflow_run_id: str) -> Optional[Dict[str, Any]]:
    """
    Fetches the latest checkpoint for a workflow run to resume execution.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT id, workflow_run_id, step_run_id, memory_summary, memory_variables,
                   pending_tool_results, recent_messages, pending_step_ids, next_step_name,
                   checkpoint_reason, sequence_num, tenant_id, created_at
            FROM checkpoints
            WHERE workflow_run_id = %s
            ORDER BY sequence_num DESC
            LIMIT 1;
        """, (workflow_run_id,))
        row = cur.fetchone()
        if not row:
            return None
            
        return {
            "id": row[0],
            "workflow_run_id": row[1],
            "step_run_id": row[2],
            "memory_summary": row[3],
            "memory_variables": row[4],
            "pending_tool_results": row[5],
            "recent_messages": row[6],
            "pending_step_ids": row[7],
            "next_step_name": row[8],
            "checkpoint_reason": row[9],
            "sequence_num": row[10],
            "tenant_id": row[11],
            "created_at": row[12]
        }
