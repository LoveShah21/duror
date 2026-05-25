import os
import psycopg2

DB_URL = os.getenv("DATABASE_URL", "postgresql://duror:duror_password@localhost:5432/duror")

def migrate():
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()
    
    # Check if V7 migration is already applied
    cur.execute("SELECT EXISTS (SELECT FROM pg_tables WHERE schemaname = 'public' AND tablename  = 'human_tasks');")
    exists_v7 = cur.fetchone()[0]
    
    if not exists_v7:
        print("Applying migration V7...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V7__create_human_tasks.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V7 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V7: {e}")
            raise e
    else:
        print("Migration V7 (human_tasks) already applied.")

    # Check if V8 migration is already applied
    cur.execute("""
        SELECT EXISTS (
            SELECT FROM information_schema.columns 
            WHERE table_name = 'step_runs' AND column_name = 'last_heartbeat_at'
        );
    """)
    exists_v8 = cur.fetchone()[0]
    
    if not exists_v8:
        print("Applying migration V8...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V8__add_last_heartbeat_at.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V8 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V8: {e}")
            raise e
    else:
        print("Migration V8 (last_heartbeat_at) already applied.")

    # Check if V9 migration is already applied
    cur.execute("""
        SELECT EXISTS (
            SELECT FROM information_schema.columns 
            WHERE table_name = 'step_runs' AND column_name = 'input_tokens'
        );
    """)
    exists_v9 = cur.fetchone()[0]
    
    if not exists_v9:
        print("Applying migration V9...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V9__add_cost_columns.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V9 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V9: {e}")
            raise e
    else:
        print("Migration V9 already applied.")

    # Check if V10 migration is already applied
    cur.execute("""
        SELECT EXISTS (
            SELECT FROM information_schema.columns 
            WHERE table_name = 'workflow_runs' AND column_name = 'total_cost_usd'
        );
    """)
    exists_v10 = cur.fetchone()[0]
    
    if not exists_v10:
        print("Applying migration V10...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V10__add_workflow_cost.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V10 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V10: {e}")
            raise e
    else:
        print("Migration V10 already applied.")

    # Check if V11 migration is already applied
    cur.execute("""
        SELECT EXISTS (
            SELECT FROM information_schema.columns 
            WHERE table_name = 'workflow_runs' AND column_name = 'otel_trace_id'
        );
    """)
    exists_v11 = cur.fetchone()[0]
    
    if not exists_v11:
        print("Applying migration V11...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V11__add_otel_trace_columns.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V11 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V11: {e}")
            raise e
    else:
        print("Migration V11 already applied.")

    # Check if V12 migration is already applied
    cur.execute("""
        SELECT EXISTS (
            SELECT FROM information_schema.columns 
            WHERE table_name = 'step_runs' AND column_name = 'eval_passed'
        );
    """)
    exists_v12 = cur.fetchone()[0]
    
    if not exists_v12:
        print("Applying migration V12...")
        migration_path = os.path.join(os.path.dirname(__file__), "../migrations/V12__add_eval_columns_to_step_runs.sql")
        with open(migration_path, "r") as f:
            sql = f.read()
            
        try:
            cur.execute(sql)
            conn.commit()
            print("Migration V12 applied successfully.")
        except Exception as e:
            conn.rollback()
            print(f"Error applying migration V12: {e}")
            raise e
    else:
        print("Migration V12 already applied.")

    conn.close()

if __name__ == "__main__":
    migrate()

