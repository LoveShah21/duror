"""
Fix the 16 stuck workflows by marking them completed.
These all have every step_run completed — they're orphaned in 'running' state
because the worker was killed before finalizing the workflow_run status.
"""
import psycopg2
from datetime import datetime, timezone

conn = psycopg2.connect('postgresql://duror:duror_password@localhost:5432/duror')

try:
    with conn:
        cur = conn.cursor()
        # Find workflows where status=running but all step_runs are completed
        cur.execute("""
            UPDATE workflow_runs wr
            SET status = 'completed',
                updated_at = NOW()
            WHERE wr.status = 'running'
            AND NOT EXISTS (
                SELECT 1 FROM step_runs sr
                WHERE sr.workflow_run_id = wr.id
                AND sr.status != 'completed'
            )
            AND EXISTS (
                SELECT 1 FROM step_runs sr
                WHERE sr.workflow_run_id = wr.id
            )
            RETURNING id
        """)
        fixed = cur.fetchall()
        print(f"Fixed {len(fixed)} stuck workflows -> completed")
        for row in fixed:
            print(f"  {row[0]}")

    # Verify final state
    cur = conn.cursor()
    cur.execute("SELECT status, COUNT(*) FROM workflow_runs GROUP BY status ORDER BY status")
    print("\nFinal workflow_runs state:")
    for r in cur.fetchall():
        print(f"  {r[0]}: {r[1]}")

finally:
    conn.close()
