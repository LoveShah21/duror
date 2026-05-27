import os
import time
import argparse
import logging
import psycopg2
from duror_worker.executor import WorkflowExecutor
from duror_worker.outbox import OutboxRunner
from duror_worker.tools.registry import tool_registry

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("duror-worker")

def poll_and_run(db_url: str, executor: WorkflowExecutor, outbox_runner: OutboxRunner, poll_interval: float = 1.0):
    logger.info("Duror Python worker polling loop started.")
    while True:
        try:
            # 1. Look for a pending or stale step run
            conn = psycopg2.connect(db_url)
            step_run_id = None
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            SELECT id FROM step_runs
                            WHERE (status = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= NOW()))
                               OR (status = 'in_progress' AND claimed_at < NOW() - INTERVAL '30 seconds')
                            ORDER BY created_at ASC
                            LIMIT 1
                            FOR UPDATE SKIP LOCKED;
                        """)
                        row = cur.fetchone()
                        if row:
                            step_run_id = row[0]
            finally:
                conn.close()

            # 2. Execute if found
            if step_run_id:
                logger.info(f"Found step run {step_run_id} to process.")
                try:
                    executor.run_step_run(step_run_id)
                except Exception as e:
                    logger.error(f"Execution failed for step run {step_run_id}: {e}")
                continue # Poll immediately after work

            # 3. Process pending outbox messages
            outbox_count = outbox_runner.process_pending()
            if outbox_count > 0:
                logger.info(f"Processed {outbox_count} outbox messages.")
                continue

            # No work, sleep for a bit
            time.sleep(poll_interval)

        except KeyboardInterrupt:
            logger.info("Worker shutting down gracefully.")
            break
        except Exception as e:
            logger.error(f"Error in worker main loop: {e}")
            time.sleep(poll_interval * 2)

def prune_prompt_cache_loop(db_url: str):
    logger.info("Background prompt cache pruning thread started.")
    while True:
        try:
            conn = psycopg2.connect(db_url)
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute("DELETE FROM prompt_cache WHERE expires_at < NOW();")
                conn.commit()
            finally:
                conn.close()
        except Exception as e:
            logger.error(f"Error in background prompt cache pruning: {e}")
        # Sleep for an hour
        time.sleep(3600)

def main():
    parser = argparse.ArgumentParser(description="Duror Worker Process")
    parser.add_argument("--db-url", default=os.getenv("DATABASE_URL"), help="PostgreSQL connection string")
    parser.add_argument("--redis-url", default=os.getenv("REDIS_URL"), help="Redis URL")
    parser.add_argument("--worker-id", default="worker-py-1", help="Unique ID for this worker process")
    parser.add_argument("--poll-interval", type=float, default=1.0, help="Poll interval in seconds")
    
    args = parser.parse_args()

    if not args.db_url:
        logger.error("DATABASE_URL is not set and --db-url not provided.")
        return

    executor = WorkflowExecutor(
        db_url=args.db_url,
        redis_url=args.redis_url,
        worker_id=args.worker_id
    )

    outbox_runner = OutboxRunner(
        db_url=args.db_url,
        registry=tool_registry
    )

    # Start Prometheus metrics server if METRICS_PORT is configured
    metrics_port = os.getenv("METRICS_PORT")
    if metrics_port:
        from duror_worker.metrics import start_metrics_server
        start_metrics_server(int(metrics_port))

    # Start background hourly prompt cache pruning thread
    import threading
    pruner_thread = threading.Thread(
        target=prune_prompt_cache_loop,
        args=(args.db_url,),
        daemon=True
    )
    pruner_thread.start()

    poll_and_run(args.db_url, executor, outbox_runner, args.poll_interval)

if __name__ == "__main__":
    main()
