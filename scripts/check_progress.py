import psycopg2

conn = psycopg2.connect('postgresql://duror:duror_password@localhost:5432/duror')
cur = conn.cursor()

cur.execute('SELECT status, COUNT(*) FROM workflow_runs GROUP BY status ORDER BY status')
print("=== workflow_runs ===")
total = 0
for r in cur.fetchall():
    print(f"  {r[0]}: {r[1]}")
    total += r[1]
print(f"  TOTAL: {total}")

cur.execute("SELECT status, COUNT(*) FROM step_runs GROUP BY status ORDER BY status")
print("\n=== step_runs ===")
for r in cur.fetchall():
    print(f"  {r[0]}: {r[1]}")

cur.execute("SELECT COUNT(*) FROM pg_stat_activity WHERE datname='duror'")
print(f"\n  DB connections: {cur.fetchone()[0]}")

# Estimate throughput - completed step_runs
cur.execute("""
  SELECT COUNT(*) FROM step_runs sr
  JOIN workflow_runs wr ON sr.workflow_run_id = wr.id
  WHERE sr.status = 'completed' AND wr.status = 'running'
""")
print(f"  In-flight completed steps (for running workflows): {cur.fetchone()[0]}")

conn.close()
