import psycopg2

conn = psycopg2.connect("postgresql://duror:duror_password@localhost:5432/duror")
cur = conn.cursor()
cur.execute("SELECT failure_reason, error_message FROM workflow_runs ORDER BY created_at DESC LIMIT 1;")
print("Workflow Runs:", cur.fetchone())

cur.execute("SELECT step_name, status, error_message, error_type FROM step_runs ORDER BY created_at DESC LIMIT 5;")
for row in cur.fetchall():
    print("Step Runs:", row)
conn.close()
