"""
Diagnose and fix the 16 stuck 'running' workflows.
These have all step_runs completed but workflow_runs still shows 'running'.
"""
import psycopg2
import psycopg2.extras
import json

conn = psycopg2.connect('postgresql://duror:duror_password@localhost:5432/duror')
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

# Find stuck workflows
cur.execute("""
    SELECT wr.id, wr.status, wr.workflow_name, wr.updated_at,
           COUNT(sr.id) as total_steps,
           SUM(CASE WHEN sr.status='completed' THEN 1 ELSE 0 END) as completed_steps,
           SUM(CASE WHEN sr.status='in_progress' THEN 1 ELSE 0 END) as in_progress_steps,
           SUM(CASE WHEN sr.status='pending' THEN 1 ELSE 0 END) as pending_steps,
           SUM(CASE WHEN sr.status='failed' THEN 1 ELSE 0 END) as failed_steps
    FROM workflow_runs wr
    LEFT JOIN step_runs sr ON sr.workflow_run_id = wr.id
    WHERE wr.status = 'running'
    GROUP BY wr.id
    LIMIT 20
""")
stuck = cur.fetchall()

print(f"Found {len(stuck)} stuck workflows")
for w in stuck:
    print(f"  {w['id']}: total={w['total_steps']} completed={w['completed_steps']} in_progress={w['in_progress_steps']} pending={w['pending_steps']} failed={w['failed_steps']} updated_at={w['updated_at']}")

# Check if any have pending/in_progress steps
all_steps_done = all(
    w['in_progress_steps'] == 0 and w['pending_steps'] == 0
    for w in stuck
)
print(f"\nAll steps done for stuck workflows: {all_steps_done}")

conn.close()
