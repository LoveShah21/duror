import os
import psycopg2

DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")

def migrate():
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()

    def table_exists(table_name: str) -> bool:
        cur.execute("SELECT EXISTS (SELECT FROM pg_tables WHERE schemaname = 'public' AND tablename = %s);", (table_name,))
        return cur.fetchone()[0]

    def column_exists(table_name: str, column_name: str) -> bool:
        cur.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.columns 
                WHERE table_name = %s AND column_name = %s
            );
        """, (table_name, column_name))
        return cur.fetchone()[0]

    def index_exists(index_name: str) -> bool:
        cur.execute("SELECT EXISTS (SELECT FROM pg_indexes WHERE indexname = %s);", (index_name,))
        return cur.fetchone()[0]

    def run_sql_file(v_num: int, filename: str):
        print(f"Applying migration V{v_num} ({filename})...")
        migration_path = os.path.join(os.path.dirname(__file__), f"../migrations/{filename}")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print(f"Migration V{v_num} applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V{v_num}: {e}")
            raise e

    # V1__create_workflow_runs.sql
    if not table_exists("workflow_runs"):
        run_sql_file(1, "V1__create_workflow_runs.sql")
    else:
        print("Migration V1 already applied.")

    # V2__create_step_runs.sql
    if not table_exists("step_runs"):
        run_sql_file(2, "V2__create_step_runs.sql")
    else:
        print("Migration V2 already applied.")

    # V3__create_checkpoints.sql
    if not table_exists("checkpoints"):
        run_sql_file(3, "V3__create_checkpoints.sql")
    else:
        print("Migration V3 already applied.")

    # V4__create_tool_invocations.sql
    if not table_exists("tool_invocations"):
        run_sql_file(4, "V4__create_tool_invocations.sql")
    else:
        print("Migration V4 already applied.")

    # V5__create_outbox.sql
    if not table_exists("outbox"):
        run_sql_file(5, "V5__create_outbox.sql")
    else:
        print("Migration V5 already applied.")

    # V6__create_indexes.sql
    if not index_exists("idx_workflow_runs_tenant_id"):
        run_sql_file(6, "V6__create_indexes.sql")
    else:
        print("Migration V6 already applied.")

    # V7__create_human_tasks.sql
    if not table_exists("human_tasks"):
        run_sql_file(7, "V7__create_human_tasks.sql")
    else:
        print("Migration V7 already applied.")

    # V8__add_last_heartbeat_at.sql
    if not column_exists("step_runs", "last_heartbeat_at"):
        run_sql_file(8, "V8__add_last_heartbeat_at.sql")
    else:
        print("Migration V8 already applied.")

    # V9__add_cost_columns.sql
    if not column_exists("step_runs", "input_tokens"):
        run_sql_file(9, "V9__add_cost_columns.sql")
    else:
        print("Migration V9 already applied.")

    # V10__add_workflow_cost.sql
    if not column_exists("workflow_runs", "total_cost_usd"):
        run_sql_file(10, "V10__add_workflow_cost.sql")
    else:
        print("Migration V10 already applied.")

    # V11__add_otel_trace_columns.sql
    if not column_exists("workflow_runs", "otel_trace_id"):
        run_sql_file(11, "V11__add_otel_trace_columns.sql")
    else:
        print("Migration V11 already applied.")

    # V12__add_eval_columns_to_step_runs.sql
    if not column_exists("step_runs", "eval_passed"):
        run_sql_file(12, "V12__add_eval_columns_to_step_runs.sql")
    else:
        print("Migration V12 already applied.")

    # V13__add_cost_policy.sql
    if not column_exists("workflow_runs", "cost_ceiling_usd"):
        run_sql_file(13, "V13__add_cost_policy.sql")
    else:
        print("Migration V13 already applied.")

    # V14__create_prompt_cache.sql
    if not table_exists("prompt_cache"):
        run_sql_file(14, "V14__create_prompt_cache.sql")
    else:
        print("Migration V14 already applied.")

    conn.close()

if __name__ == "__main__":
    migrate()
